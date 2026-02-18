"""
Decoder for Roon binary protocol proactive data (SHORT_ACK 0x05 and DATA 0x03).

Uses TYPE_SCHEMA definitions to properly deserialize tagged field data from
the server's proactive push stream. Resolves the double? vs bool ambiguity
by knowing field types from the schema.

Serialization rules by type_tag (from TYPE_SCHEMA):
    0x00: int       → BE varint
    0x01: long      → BE varint
    0x02: bool      → single byte (0x00/0x01)
    0x03: GUID      → 16 raw bytes
    0x08: DateTime  → 8 bytes (LE int64 ticks)
    0x09: enum      → BE varint
    0x0a: int?      → 0x01 + BE varint | 0x00
    0x0b: long?     → 0x01 + BE varint | 0x00
    0x0d: Sooid?    → 0x01 + sooid | 0x00
    0x0e: IList<T>  → BE count + items
    0x0f: double?   → 0x01 + 8-byte LE double | 0x00
    0x12: DateTime? → 0x01 + 8 bytes | 0x00
    0x14: string    → BE len + UTF-8
    0x17: object    → DUAL MODE:
                       first=0x01 → inline: 01 <LE:type_id> <BE:obj_len> <data>
                       first≥0x02 → slot_ref: <BE:varint>
                       first=0x00 → null
    0x18: inline obj → BE len + raw data (no type_id prefix)
"""

from __future__ import annotations

import json
import logging
import struct
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .varint import decode_be, decode_le

log = logging.getLogger(__name__)

# Load type schemas
_SCHEMA_PATH = Path(__file__).parent / 'type_schemas.json'
_SCHEMAS: dict[int, dict] = {}

# Build field lookup: for each type_id, map tag (1-based) → field info
_FIELD_MAP: dict[int, dict[int, dict]] = {}


def _load_schemas() -> None:
    """Load type schemas from JSON file."""
    global _SCHEMAS, _FIELD_MAP
    if _SCHEMAS:
        return
    if not _SCHEMA_PATH.exists():
        return
    raw = json.loads(_SCHEMA_PATH.read_text())
    for tid_str, schema in raw.items():
        tid = int(tid_str)
        _SCHEMAS[tid] = schema
        fmap = {}
        for f in schema.get('fields', []):
            tag = f['index'] + 1  # Tags are 1-based in serialized data
            fmap[tag] = f
        _FIELD_MAP[tid] = fmap


def get_schema(type_id: int) -> dict | None:
    """Get schema for a type_id."""
    _load_schemas()
    return _SCHEMAS.get(type_id)


def get_field_map(type_id: int) -> dict[int, dict]:
    """Get field map (tag → field info) for a type_id."""
    _load_schemas()
    return _FIELD_MAP.get(type_id, {})


def register_schema(schema: dict) -> None:
    """Dynamically register a new type schema (from live TYPE_SCHEMA messages).

    Args:
        schema: Dict with keys: type_id, short_name, name, fields, field_count.
    """
    _load_schemas()
    tid = schema['type_id']
    _SCHEMAS[tid] = schema
    fmap = {}
    for f in schema.get('fields', []):
        tag = f['index'] + 1
        fmap[tag] = f
    _FIELD_MAP[tid] = fmap


# Type tag → serialization format
# None means first field (type determined by dotnet_type string)
NULLABLE_TAGS = {0x0a, 0x0b, 0x0d, 0x0f, 0x12}  # Use 01/00 has-value prefix
VARINT_TAGS = {0x00, 0x01, 0x09}  # Plain BE varint
BOOL_TAG = 0x02
STRING_TAG = 0x14
OBJREF_TAG = 0x17
INLINE_OBJ_TAG = 0x18
LIST_TAG = 0x0e
GUID_TAG = 0x03
DATETIME_TAG = 0x08

# ---------------------------------------------------------------------------
# Enum definitions derived from Roon's public metadata model documentation.
# Enum fields are serialized as BE varint (tag 0x09). The numeric values are
# zero-indexed .NET enum ordinals — ordering from the public docs.
# ---------------------------------------------------------------------------

# Album.Type — "Main, Single, Other, Unknown, Extended Play, Soundtrack"
ALBUM_TYPE = {
    0: "Main",
    1: "Single",
    2: "Other",
    3: "Unknown",
    4: "ExtendedPlay",
    5: "Soundtrack",
}

# Performer.Type — "Individual or Group"
PERFORMER_TYPE = {
    0: "Individual",
    1: "Group",
}

# Credit.Type — six categories that drive all credit display/merge logic
CREDIT_CATEGORY = {
    0: "MainPerformer",
    1: "Performer",
    2: "Ensemble",
    3: "Composer",
    4: "Conductor",
    5: "Production",
}

# Enum type name → value lookup (used by decode_object_fields)
_ENUM_DEFS: dict[str, dict[int, str]] = {
    "Sooloos.Broker.Api.AlbumType": ALBUM_TYPE,
    "Sooloos.Broker.Api.PerformerType": PERFORMER_TYPE,
    "Sooloos.Broker.Api.CreditType": CREDIT_CATEGORY,
}


@dataclass
class DecodedField:
    """A decoded field from proactive data."""
    tag: int
    field_name: str
    field_type: str
    value: Any
    raw_bytes: bytes = b''


@dataclass
class DecodedObject:
    """A decoded object from SHORT_ACK or DATA content."""
    slot_ref: int
    type_id: int | None = None
    type_name: str | None = None
    fields: list[DecodedField] = field(default_factory=list)
    raw_size: int = 0

    def get(self, name: str) -> Any:
        """Get field value by name."""
        for f in self.fields:
            if f.field_name == name:
                return f.value
        return None

    def to_dict(self) -> dict[str, Any]:
        """Convert to a simple dict of field_name → value."""
        result = {'_slot_ref': self.slot_ref}
        if self.type_name:
            result['_type'] = self.type_name
        for f in self.fields:
            result[f.field_name] = f.value
        return result


def _infer_first_field_type_tag(dotnet_type: str) -> int | None:
    """Infer the serialization type_tag for the first field (which has tag=None in schema)."""
    if dotnet_type == 'string':
        return STRING_TAG
    elif dotnet_type == 'bool':
        return BOOL_TAG
    elif dotnet_type == 'int':
        return 0x00
    elif dotnet_type == 'long':
        return 0x01
    elif dotnet_type == 'int?':
        return 0x0a
    elif dotnet_type == 'long?':
        return 0x0b
    elif dotnet_type == 'double?':
        return 0x0f
    elif 'System.Guid?' in dotnet_type:
        return 0x0d  # Nullable GUID treated like nullable sooid
    elif 'System.Guid' in dotnet_type:
        return GUID_TAG
    elif 'System.Sooid?' in dotnet_type:
        return 0x0d
    elif 'IList' in dotnet_type or 'DataList' in dotnet_type:
        return OBJREF_TAG  # Lists are typically object references
    elif 'System.DateTime?' in dotnet_type:
        return 0x12
    elif 'System.DateTime' in dotnet_type:
        return DATETIME_TAG
    elif 'ProfileData' in dotnet_type:
        return INLINE_OBJ_TAG
    elif dotnet_type.startswith('Sooloos.'):
        return INLINE_OBJ_TAG  # Custom types are inline objects
    return None


def _read_field_value(data: bytes, pos: int, type_tag: int) -> tuple[Any, int]:
    """Read a field value based on its type_tag.

    Returns (value, bytes_consumed).
    """
    if type_tag == STRING_TAG:
        slen, c = decode_be(data, pos)
        s = data[pos + c:pos + c + slen].decode('utf-8', errors='replace')
        return s, c + slen

    elif type_tag == BOOL_TAG:
        return bool(data[pos]), 1

    elif type_tag == 0x09:  # enum — resolve to name if possible
        val, c = decode_be(data, pos)
        return val, c

    elif type_tag == 0x00:  # int
        val, c = decode_be(data, pos)
        return val, c

    elif type_tag == 0x01:  # long
        val, c = decode_be(data, pos)
        return val, c

    elif type_tag == 0x0a:  # int?
        has_val = data[pos]
        if has_val:
            val, c = decode_be(data, pos + 1)
            return val, 1 + c
        return None, 1

    elif type_tag == 0x0b:  # long?
        has_val = data[pos]
        if has_val:
            val, c = decode_be(data, pos + 1)
            return val, 1 + c
        return None, 1

    elif type_tag == 0x0f:  # double?
        has_val = data[pos]
        if has_val:
            d = struct.unpack('<d', data[pos + 1:pos + 9])[0]
            return d, 9
        return None, 1

    elif type_tag == 0x12:  # DateTime?
        has_val = data[pos]
        if has_val:
            ticks = struct.unpack('<q', data[pos + 1:pos + 9])[0]
            return ticks, 9
        return None, 1

    elif type_tag == 0x0d:  # Sooid? / Guid?
        has_val = data[pos]
        if has_val:
            slen, c = decode_be(data, pos + 1)
            sooid = data[pos + 1 + c:pos + 1 + c + slen]
            return _decode_sooid(sooid), 1 + c + slen
        return None, 1

    elif type_tag == GUID_TAG:  # GUID (16 bytes)
        return data[pos:pos + 16].hex(), 16

    elif type_tag == DATETIME_TAG:  # DateTime (8 bytes)
        ticks = struct.unpack('<q', data[pos:pos + 8])[0]
        return ticks, 8

    elif type_tag == OBJREF_TAG:  # 0x17 — inline object OR slot reference
        first = data[pos]
        if first == 0x00:
            # Null
            return None, 1
        elif first == 0x01:
            # Inline: 01 <LE:type_id> <BE:obj_len> <data>
            p = pos + 1
            inner_type_id, c = decode_le(data, p)
            p += c
            obj_len, c = decode_be(data, p)
            p += c
            obj_data = data[p:p + obj_len]
            # Try recursive decode if we have a schema for this type
            inner_schema = _SCHEMAS.get(inner_type_id)
            if inner_schema and obj_len > 0:
                try:
                    inner_fields = decode_object_fields(data, p, p + obj_len, inner_type_id)
                    result = {
                        '_type_id': inner_type_id,
                        '_type': inner_schema.get('short_name', '?'),
                    }
                    for f in inner_fields:
                        result[f.field_name] = f.value
                    return result, (p + obj_len) - pos
                except Exception:
                    pass
            return {
                '_inline': True,
                '_type_id': inner_type_id,
                '_size': obj_len,
            }, (p + obj_len) - pos
        else:
            # Slot reference: <BE:varint>
            val, c = decode_be(data, pos)
            return {'_ref': val}, c

    elif type_tag == INLINE_OBJ_TAG:  # 0x18 — inline sub-object (no type_id)
        obj_len, c = decode_be(data, pos)
        obj_data = data[pos + c:pos + c + obj_len]
        return {'_inline': True, '_size': obj_len, '_hex': obj_data.hex(' ') if len(obj_data) <= 32 else obj_data[:32].hex(' ') + '...'}, c + obj_len

    elif type_tag == LIST_TAG:  # IList
        count, c = decode_be(data, pos)
        items = []
        p = pos + c
        for _ in range(count):
            slen, sc = decode_be(data, p)
            item = data[p + sc:p + sc + slen]
            items.append(_decode_sooid(item))
            p += sc + slen
        return items, p - pos

    else:
        # Unknown — try to read as BE varint
        val, c = decode_be(data, pos)
        return val, c


def _decode_sooid(data: bytes) -> str:
    """Decode a sooid to a human-readable string.

    Sooid (Sooloos Object ID) prefixes map to external metadata services
    and internal identifiers per Roon's metadata model.
    """
    PREFIXES = {
        # External metadata services
        b'\xbf\x00': 'rovi:',             # Rovi performer ID (digits)
        b'\x79\x00': 'allmusic-work:',    # AllMusic work ID (MW*)
        b'\x7a\x00': 'allmusic-artist:',  # AllMusic artist ID (MN*)
        b'\xa7\x00': 'tidal:',            # Tidal artist/album/track ID
        b'\xc9\x00': 'qobuz:',            # Qobuz artist/album/track ID
        b'\xcb\x00': 'kkbox:',            # KKBox artist/album/track ID
        # Internal identifiers
        b'\xae\x01': 'broker-guid:',      # Binary album/track GUID
        b'\x5e\x01': 'roon-entity:',      # Roon cloud entity ID
        b'\xce\x00': 'roon-hash:',        # Roon content hash
        b'\x3f\x01': 'nav-context:',      # Navigation context (16-byte GUID)
    }
    if len(data) >= 2:
        prefix = data[:2]
        if prefix in PREFIXES:
            content = data[2:]
            try:
                text = content.decode('ascii')
                if text.isprintable():
                    return PREFIXES[prefix] + text
            except (UnicodeDecodeError, ValueError):
                pass
            return PREFIXES[prefix] + content.hex()
    return data.hex()


def decode_object_fields(data: bytes, pos: int, end: int,
                         type_id: int | None = None) -> list[DecodedField]:
    """Decode tagged fields from serialized object data.

    Args:
        data: Raw bytes containing the object fields.
        pos: Start position in data.
        end: End position (exclusive).
        type_id: Type ID for schema lookup (if known).

    Returns:
        List of decoded fields.
    """
    field_map = get_field_map(type_id) if type_id else {}
    fields = []

    while pos < end:
        tag = data[pos]
        if tag == 0x00:  # End marker
            pos += 1
            break
        pos += 1

        field_info = field_map.get(tag)
        if field_info:
            fname = field_info['name']
            ftype = field_info['type']
            # Determine type_tag for serialization
            schema_tag = field_info.get('tag')
            if schema_tag is not None:
                type_tag = schema_tag
            else:
                # First field — infer from dotnet type
                type_tag = _infer_first_field_type_tag(ftype)
                if type_tag is None:
                    type_tag = 0x00  # Fallback to varint
        else:
            fname = f'field_{tag}'
            ftype = '?'
            type_tag = None

        try:
            if type_tag is not None:
                value, consumed = _read_field_value(data, pos, type_tag)
                # Resolve enum values to human-readable names
                if type_tag == 0x09 and isinstance(value, int):
                    enum_def = _ENUM_DEFS.get(ftype)
                    if enum_def and value in enum_def:
                        value = enum_def[value]
                fields.append(DecodedField(
                    tag=tag, field_name=fname, field_type=ftype, value=value,
                ))
                pos += consumed
            else:
                # Unknown type — try common heuristics
                value, consumed = _guess_field_value(data, pos)
                fields.append(DecodedField(
                    tag=tag, field_name=fname, field_type='?', value=value,
                ))
                pos += consumed
        except (ValueError, IndexError, struct.error) as e:
            fields.append(DecodedField(
                tag=tag, field_name=fname, field_type=ftype,
                value=f'ERROR: {e}',
            ))
            break

    return fields


def _guess_field_value(data: bytes, pos: int) -> tuple[Any, int]:
    """Try to guess a field value without schema info."""
    # Try string (length-prefixed)
    try:
        slen, c = decode_be(data, pos)
        if 1 <= slen <= 2000 and pos + c + slen <= len(data):
            candidate = data[pos + c:pos + c + slen]
            if all(b >= 0x20 or b in (0x0a, 0x0d, 0x09) for b in candidate):
                return candidate.decode('utf-8', errors='replace'), c + slen
    except (ValueError, IndexError):
        pass

    # Fallback: single BE varint
    val, c = decode_be(data, pos)
    return val, c


# ---------------------------------------------------------------------------
# Type IDs for Roon's metadata entity types.
# Each entity has a Lite variant (streamed via proactive data) and a Full
# variant (returned by RPC calls with additional relationships/content).
# Naming follows Roon's public metadata model documentation.
# ---------------------------------------------------------------------------

# Core metadata entities — Lite (proactive push data)
PERFORMER_LITE_TYPE_ID = 10499   # Artist/Composer/Conductor/Producer
ALBUM_LITE_TYPE_ID = 8963        # Album (with 60 fields)
TRACK_LITE_TYPE_ID = 9987        # Track (with 56 fields)
WORK_LITE_TYPE_ID = 10115        # Composition/Work (with 28 fields)
PERFORMANCE_LITE_TYPE_ID = 10243 # Performance: links Composition → Tracks
GENRE_LITE_TYPE_ID = 12419       # Genre (hierarchical, 7 fields)

# Core metadata entities — Full (RPC responses)
PERFORMER_TYPE_ID = 11267        # Full Performer (89 fields: bios, relationships)
ALBUM_TYPE_ID = 10119            # Full Album (92 fields: credits, review, tracks)
TRACK_TYPE_ID = 11139            # Full Track (64 fields)
WORK_TYPE_ID = 10755             # Full Work (35 fields: parts, images)
PERFORMANCE_TYPE_ID = 10371      # Full Performance (16 fields)

# Supporting types
CREDIT_TYPE_ID = 513             # Credit: Performer + Role + Category
IMAGE_TYPE_ID = 6530             # Image (URL, dimensions)
LYRICS_TYPE_ID = 9535            # Lyrics (text, LRC, author, publisher)

# Internal protocol types
PERSISTENT_PERFORMER_ID_TYPE_ID = 63


def decode_proactive_content(data: bytes, type_id: int | None = None) -> DecodedObject:
    """Decode a SHORT_ACK or DATA proactive content payload.

    Format: <BE:slot_ref> <LE:type_id> <tagged_fields>

    The second varint after slot_ref is the TYPE_ID encoded as an LE varint
    (same encoding as method_marker and schema_type_ref). This identifies the
    object type for proper schema-based field decoding.

    Args:
        data: Raw content bytes (after 0x05/0x03 + length prefix).
        type_id: Known type ID (override). If None, reads from data.

    Returns:
        Decoded object with fields.
    """
    _load_schemas()
    pos = 0

    # Parse slot_ref (BE varint)
    slot_ref, c = decode_be(data, pos)
    pos += c

    # Parse type_id (LE varint — same encoding as protocol identifiers)
    embedded_type_id, c = decode_le(data, pos)
    pos += c

    if type_id is None:
        type_id = embedded_type_id

    end = len(data)

    schema = _SCHEMAS.get(type_id) if type_id else None
    type_name = schema['short_name'] if schema else None

    if not schema and type_id:
        # Unknown type_id — log for protocol analysis
        preview = data[pos:min(pos + 48, end)].hex() if pos < end else '-'
        log.info(
            "Unknown type_id %d (0x%04x) slot=%d size=%d data=%s",
            type_id, type_id, slot_ref, len(data), preview,
        )

    fields = decode_object_fields(data, pos, end, type_id)

    return DecodedObject(
        slot_ref=slot_ref,
        type_id=type_id,
        type_name=type_name,
        fields=fields,
        raw_size=len(data),
    )


def decode_proactive_from_pcap(pcap_file: str | Path,
                                max_count: int = 50,
                                include_data: bool = True) -> list[DecodedObject]:
    """Extract and decode proactive push messages from a pcap file.

    Decodes both SHORT_ACK (0x05) and DATA (0x03) messages.

    Returns list of decoded objects.
    """
    from .parse_type_schema import extract_s2c_stream

    stream = extract_s2c_stream(pcap_file)

    objects = []
    pos = 0
    while pos < len(stream) and len(objects) < max_count:
        b = stream[pos]
        try:
            if b == 0x05 or (b == 0x03 and include_data):
                pos += 1
                clen, c = decode_be(stream, pos)
                pos += c
                if clen > 5 and pos + clen <= len(stream):
                    content = bytes(stream[pos:pos + clen])
                    try:
                        obj = decode_proactive_content(content)
                        objects.append(obj)
                    except Exception:
                        pass
                pos += clen
            elif b == 0x03:  # DATA skipped when include_data=False
                pos += 1
                clen, c = decode_be(stream, pos)
                pos += c
                pos += clen
            elif b == 0x46:
                pos += 3
            elif b == 0xC0:
                pos += 1
                _, c = decode_be(stream, pos); pos += c
                plen, c = decode_be(stream, pos); pos += c
                pos += plen
            elif b == 0x07:
                pos += 1
                clen, c = decode_be(stream, pos); pos += c
                pos += clen
            elif b == 0x80:
                pos += 1
                clen, c = decode_be(stream, pos); pos += c
                pos += clen
            else:
                pos += 1
        except (ValueError, IndexError):
            pos += 1

    return objects


# Backwards compatibility
decode_short_ack_from_pcap = decode_proactive_from_pcap
