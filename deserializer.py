"""
Deserializer for Sooloos DistributedBroker serialized .NET objects.

The serialization format uses:
  - BE varints for string lengths and object sizes
  - Numbered fields (1-byte tag + typed value)
  - 0x00 as end-of-object marker
  - Type references preceding each object in collections

Supported types:
  - LocalizedDescriptionContainer (biography/review responses)
  - LocalizedDescriptionText (individual text blobs)
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .varint import decode_be


@dataclass
class LocalizedDescriptionText:
    """A single text blob with source attribution."""

    source: str | None = None
    language: str | None = None
    text: str | None = None
    author: str | None = None
    source_url: str | None = None


@dataclass
class LocalizedDescriptionContainer:
    """Container for biography/review text from GetLocalizedEntityText."""

    blobs: list[LocalizedDescriptionText] = field(default_factory=list)


def read_string(data: bytes | memoryview, offset: int) -> tuple[str, int]:
    """Read a BE-varint-length-prefixed UTF-8 string.

    Returns (string_value, total_bytes_consumed).
    """
    length, varint_size = decode_be(data, offset)
    start = offset + varint_size
    end = start + length
    if end > len(data):
        raise ValueError(
            f"string at offset {offset}: length {length} exceeds buffer "
            f"(need {end}, have {len(data)})"
        )
    return data[start:end].decode("utf-8"), varint_size + length


def _parse_text_blob(
    data: bytes | memoryview, offset: int, size: int
) -> tuple[LocalizedDescriptionText, int]:
    """Parse a LocalizedDescriptionText from buffer.

    Fields: 01=Source, 02=Language, 03=Text, 04=Author, 05=SourceUrl.
    """
    blob = LocalizedDescriptionText()
    pos = offset
    limit = offset + size

    while pos < limit:
        tag = data[pos]
        if tag == 0x00:
            pos += 1
            break
        pos += 1

        value, consumed = read_string(data, pos)
        pos += consumed

        if tag == 0x01:
            blob.source = value
        elif tag == 0x02:
            blob.language = value
        elif tag == 0x03:
            blob.text = value
        elif tag == 0x04:
            blob.author = value
        elif tag == 0x05:
            blob.source_url = value

    return blob, pos - offset


def _find_data_start(data: bytes | memoryview) -> int:
    """Find where serialized data begins, skipping any type schema prefix.

    The response buffer may start with a 0x07 TYPE_SCHEMA section
    containing .NET type definitions. The schema ends with 0x00
    after the last type name.
    """
    marker = b"DataList<Sooloos.Broker.Api.LocalizedDescriptionText>"
    idx = bytes(data).find(marker)
    if idx >= 0:
        pos = idx + len(marker)
        while pos < len(data) and data[pos] != 0x00:
            pos += 1
        if pos < len(data):
            return pos + 1
    return 0


def parse_localized_description_container(
    data: bytes | bytearray | memoryview,
) -> LocalizedDescriptionContainer:
    """Parse a LocalizedDescriptionContainer from a biography response.

    This is the main entry point for parsing responses from
    GetLocalizedEntityText RPC calls.

    The response may include a type schema prefix (0x07 messages)
    which is automatically skipped.

    Args:
        data: Raw response bytes (concatenated TCP chunks).

    Returns:
        Container with parsed text blobs (Wikipedia, Rovi, etc.).
    """
    if isinstance(data, (bytes, bytearray)):
        view = memoryview(data)
    else:
        view = data

    pos = _find_data_start(data)
    result = LocalizedDescriptionContainer()

    # Scan through envelope varints to find the DataList.
    # Pattern: <envelope_varints...> <item_count> 01 55 <size_varint> <blob_data>
    while pos < len(data) - 3:
        value, consumed = decode_be(data, pos)
        next_pos = pos + consumed

        # Check if this varint is followed by the item pattern: 01 55
        if (
            1 <= value <= 10
            and next_pos + 1 < len(data)
            and data[next_pos] == 0x01
            and data[next_pos + 1] == 0x55
        ):
            item_count = value
            pos = next_pos

            for _ in range(item_count):
                if pos >= len(data) or data[pos] != 0x01:
                    break
                pos += 1  # skip 0x01 marker

                _type_ref, type_consumed = decode_be(data, pos)
                pos += type_consumed

                size, size_consumed = decode_be(data, pos)
                pos += size_consumed

                blob, blob_consumed = _parse_text_blob(data, pos, size)
                result.blobs.append(blob)
                pos += blob_consumed
            break

        pos = next_pos

    return result
