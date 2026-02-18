"""
Live test: Analyze proactive data stream and GetPerformerLite.

Connects to the Roon Core, collects ALL incoming data for analysis:
1. Type schemas sent during connection
2. Proactive PerformerLite objects pushed by the server
3. GetPerformerLite call and response parsing
4. Subscription/flow control pattern analysis

Run with: python -m pytest sooloos/tests/test_live_proactive.py -v -s
"""

from __future__ import annotations

import asyncio
import logging
import os
import struct
import sys
from pathlib import Path

import pytest
import pytest_asyncio

from sooloos.connection import SooloosConnection
from sooloos.varint import decode_be, decode_le, encode_be, encode_le

CORE_IP = os.environ.get("ROON_CORE_IP", "")
CORE_PORT = int(os.environ.get("ROON_CORE_PORT", "9332"))
CORE_ID = os.environ.get("ROON_CORE_ID", "")

logging.basicConfig(level=logging.INFO, stream=sys.stderr)
log = logging.getLogger(__name__)


def find_strings(data, min_len=4):
    result = []
    current = []
    start = -1
    for i, b in enumerate(data):
        if 32 <= b < 127:
            if not current:
                start = i
            current.append(chr(b))
        else:
            if len(current) >= min_len:
                result.append((start, "".join(current)))
            current = []
    if len(current) >= min_len:
        result.append((start, "".join(current)))
    return result


def parse_type_schema(content: bytes) -> dict:
    """Parse a TYPE_SCHEMA content payload."""
    pos = 0
    type_id, c = decode_le(content, pos); pos += c
    name_len, c = decode_be(content, pos); pos += c
    type_name = content[pos:pos+name_len].decode("utf-8", errors="replace")
    pos += name_len

    fields = []
    if pos < len(content) and content[pos] != 0x00:
        field_count = content[pos]; pos += 1

        for fi in range(field_count):
            if fi > 0 and pos < len(content):
                _tag = content[pos]; pos += 1

            if pos >= len(content) or content[pos] == 0x00:
                break

            try:
                desc_len, c = decode_be(content, pos); pos += c
                if pos + desc_len <= len(content):
                    desc = content[pos:pos+desc_len].decode("utf-8", errors="replace")
                    pos += desc_len

                    space = desc.find(" ")
                    if space > 0:
                        ftype = desc[:space]
                        fname = desc[space+1:].split("::")[-1] if "::" in desc else desc[space+1:]
                    else:
                        ftype = desc
                        fname = "?"

                    fields.append({"name": fname, "type": ftype})
            except (ValueError, IndexError):
                break

    return {"type_id": type_id, "type_name": type_name, "fields": fields}


class DataCollector:
    """Collects and parses ALL incoming data from the server."""

    def __init__(self):
        self.raw_chunks: list[bytes] = []
        self.type_schemas: list[dict] = []
        self.rpc_responses: list[dict] = []
        self.resp_acks: list[tuple[int, int]] = []
        self.other_messages: list[tuple[int, bytes]] = []  # (msg_type, data)

        # Buffer for parsing
        self._buf = bytearray()

    def on_data(self, data: bytes):
        """Called for each TCP chunk received."""
        self.raw_chunks.append(data)
        self._buf.extend(data)
        self._try_parse()

    def _try_parse(self):
        """Try to parse complete messages from the buffer."""
        while self._buf:
            start_len = len(self._buf)
            consumed = self._parse_one()
            if consumed == 0:
                break  # need more data or unknown byte
            self._buf = self._buf[consumed:]

    def _parse_one(self) -> int:
        """Try to parse one message. Returns bytes consumed (0 = incomplete)."""
        if not self._buf:
            return 0

        b0 = self._buf[0]

        # TYPE_SCHEMA
        if b0 == 0x07:
            try:
                pos = 1
                content_len, c = decode_be(self._buf, pos); pos += c
                if pos + content_len <= len(self._buf):
                    content = bytes(self._buf[pos:pos+content_len])
                    schema = parse_type_schema(content)
                    self.type_schemas.append(schema)
                    return pos + content_len
                return 0  # need more data
            except (ValueError, IndexError):
                return 1  # skip byte

        # RPC_RESPONSE
        if b0 == 0xC0:
            try:
                pos = 1
                request_id, c = decode_be(self._buf, pos); pos += c
                payload_len, c = decode_be(self._buf, pos); pos += c
                if payload_len == 0:
                    return pos  # keepalive
                if pos + payload_len <= len(self._buf):
                    payload = bytes(self._buf[pos:pos+payload_len])

                    # Parse status
                    status = None
                    result_data = b""
                    try:
                        sl, sc = decode_be(payload, 0)
                        if 0 < sl < 50:
                            status = payload[sc:sc+sl].decode("utf-8", errors="replace")
                            result_data = payload[sc+sl:]
                    except:
                        pass

                    self.rpc_responses.append({
                        "request_id": request_id,
                        "payload_len": payload_len,
                        "status": status,
                        "result_data": result_data,
                    })
                    return pos + payload_len
                return 0  # need more data
            except (ValueError, IndexError):
                return 1

        # RESP_ACK
        if b0 == 0x46 and len(self._buf) >= 3:
            self.resp_acks.append((self._buf[1], self._buf[2]))
            return 3

        # SUB_ACK
        if b0 == 0x41 and len(self._buf) >= 3:
            return 3

        # SHORT_ACK
        if b0 == 0x05 and len(self._buf) >= 3:
            return 3

        # CONNECT_RESP
        if b0 == 0x80:
            try:
                pos = 1
                _, c = decode_be(self._buf, pos); pos += c
                pl, c = decode_be(self._buf, pos); pos += c
                if pos + pl <= len(self._buf):
                    return pos + pl
                return 0
            except:
                return 1

        # DATA
        if b0 == 0x03:
            try:
                pos = 1
                cl, c = decode_be(self._buf, pos); pos += c
                if cl > 0 and pos + cl <= len(self._buf):
                    self.other_messages.append((0x03, bytes(self._buf[pos:pos+cl])))
                    return pos + cl
                return 0
            except:
                return 1

        # RPC_CALL (from server — proactive data)
        if b0 == 0x43:
            try:
                pos = 1
                _, c = decode_be(self._buf, pos); pos += c
                pl, c = decode_be(self._buf, pos); pos += c
                if pl > 0 and pos + pl <= len(self._buf):
                    self.other_messages.append((0x43, bytes(self._buf[pos:pos+pl])))
                    return pos + pl
                return 0
            except:
                return 1

        # POST_CONNECT / other
        if b0 == 0x42:
            try:
                pos = 1
                cl, c = decode_be(self._buf, pos); pos += c
                if cl > 0 and pos + cl <= len(self._buf):
                    return pos + cl
                return 0
            except:
                return 1

        # CONNECT_REQ (shouldn't come from server, but handle)
        if b0 == 0x47:
            try:
                pos = 1
                _, c = decode_be(self._buf, pos); pos += c
                pl, c = decode_be(self._buf, pos); pos += c
                if pos + pl <= len(self._buf):
                    return pos + pl
                return 0
            except:
                return 1

        # METHOD_REG
        if b0 == 0x06:
            try:
                pos = 1
                cl, c = decode_be(self._buf, pos); pos += c
                if cl > 0 and pos + cl <= len(self._buf):
                    return pos + cl
                return 0
            except:
                return 1

        # Unknown — skip
        return 1


@pytest_asyncio.fixture
async def connection():
    ip, port, core_id = CORE_IP, CORE_PORT, CORE_ID
    if not ip or not core_id:
        from sooloos.discovery import discover_cores, discover_binary_port
        cores = await discover_cores(timeout=5.0)
        if not cores:
            pytest.skip("No Roon Core found on the network")
        core = cores[0]
        ip = core.host
        core_id = core.unique_id
        port = await discover_binary_port(core.host, core.http_port) or port
    conn = SooloosConnection(host=ip, port=port, core_id=core_id)
    await conn.connect()
    yield conn
    await conn.close()


@pytest.mark.asyncio
async def test_proactive_data_stream(connection):
    """Connect and collect proactive data for 5 seconds to understand the subscription mechanism."""
    collector = DataCollector()
    connection._on_data = collector.on_data

    # Wait 5 seconds collecting all incoming data
    print("\n--- Collecting proactive data for 5 seconds ---")
    await asyncio.sleep(5)

    print(f"\nReceived {len(collector.raw_chunks)} TCP chunks")
    print(f"  Type schemas: {len(collector.type_schemas)}")
    print(f"  RPC responses: {len(collector.rpc_responses)}")
    print(f"  RESP_ACK: {len(collector.resp_acks)}")
    print(f"  Other messages: {len(collector.other_messages)}")

    # Show type schemas
    if collector.type_schemas:
        print(f"\n--- Type Schemas ({len(collector.type_schemas)}) ---")
        for s in collector.type_schemas[:20]:
            fields_str = ", ".join(f"{f['name']}:{f['type']}" for f in s["fields"][:5])
            print(f"  type_id={s['type_id']:6d} {s['type_name']}")
            if fields_str:
                print(f"    fields: {fields_str}")

    # Show RPC responses (proactive data)
    if collector.rpc_responses:
        print(f"\n--- RPC Responses ({len(collector.rpc_responses)}) ---")
        for r in collector.rpc_responses[:20]:
            result = r["result_data"]
            strings = find_strings(result, min_len=4)[:5]
            strs = [s[1][:60] for s in strings]
            print(f"  req_id={r['request_id']:4d} status=\"{r['status']}\" payload={r['payload_len']}b strings={strs}")

    # Show other messages
    if collector.other_messages:
        print(f"\n--- Other Messages ({len(collector.other_messages)}) ---")
        type_counts = {}
        for mt, _ in collector.other_messages:
            type_counts[mt] = type_counts.get(mt, 0) + 1
        for mt, count in type_counts.items():
            print(f"  0x{mt:02x}: {count} messages")

    # RESP_ACK analysis
    if collector.resp_acks:
        print(f"\n--- RESP_ACK patterns ({len(collector.resp_acks)}) ---")
        for i, (seq, zero) in enumerate(collector.resp_acks[:10]):
            if i < len(collector.rpc_responses):
                prev_req = collector.rpc_responses[i]["request_id"]
                print(f"  [{i}] seq={seq}, zero={zero} (prev response req_id={prev_req})")
            else:
                print(f"  [{i}] seq={seq}, zero={zero}")

    # Look for PerformerLite data in other messages
    print(f"\n--- Looking for artist data in proactive messages ---")
    artist_names = set()
    for mt, content in collector.other_messages:
        strings = find_strings(content, min_len=4)
        for off, s in strings:
            # Look for artist-like names (not type names)
            if not any(k in s for k in ["Sooloos", "Broker", "Query", "System.", "string"]):
                if len(s) > 4 and not s.startswith("0x"):
                    artist_names.add(s[:80])

    if artist_names:
        print(f"  Found {len(artist_names)} potential strings:")
        for name in sorted(artist_names)[:30]:
            print(f"    \"{name}\"")

    assert len(collector.raw_chunks) > 0, "Expected some data from server"


@pytest.mark.asyncio
async def test_get_performer_lite(connection):
    """Send GetPerformerLite call for Arcade Fire and decode the response."""
    collector = DataCollector()
    connection._on_data = collector.on_data

    # Build GetPerformerLite args
    # From the captured get-performer-lite-0.bin, the args for Meghan Trainor (544450):
    # The PersistentPerformerId contains: CoreGUID + ExternalIds (AllMusic, GUID, Tidal, Qobuz, Roon hashes, Rovi)
    #
    # For Arcade Fire (760316), we need to construct the PersistentPerformerId.
    # Looking at the captured args structure, let's try a simpler approach:
    # just send the Rovi ID and see what happens.

    # The captured args from get-performer-lite-0.bin (after method_marker + schema_ref)
    # contain a complex PersistentPerformerId structure. Let's try replaying it
    # but with a different Rovi ID.

    # Actually, let's just try sending a minimal PersistentPerformerId
    # with just the Rovi ID (bf00 prefix)
    rovi_id = "760316"  # Arcade Fire
    sooid = bytes([len(rovi_id) + 2, 0xBF, 0x00]) + rovi_id.encode("ascii")

    # The full args structure from captures includes:
    # 1. Some envelope varints
    # 2. CoreGUID as sooid (ae01 prefix)
    # 3. AllMusic ID (7a00 prefix)
    # 4. More external IDs
    # 5. Rovi ID (bf00 prefix)
    # 6. Terminator 00
    #
    # Let's try just the Rovi ID + terminator
    args = sooid + b"\x00"

    schema_ref = 15236  # GetPerformerLite

    print(f"\n--- Sending GetPerformerLite for Arcade Fire (Rovi {rovi_id}) ---")
    print(f"  Args: {args.hex(' ')}")

    try:
        response = await connection.send_rpc_call(schema_ref, args, timeout=5.0)
        print(f"\n  Response: {len(response)} bytes")
        print(f"  Hex: {response[:128].hex(' ')}")

        strings = find_strings(response, min_len=3)
        if strings:
            print(f"  Strings: {[s[1][:80] for s in strings[:20]]}")

        # Also check what the collector caught (might have type schemas)
        if collector.type_schemas:
            print(f"\n  Type schemas received with response:")
            for s in collector.type_schemas:
                print(f"    type_id={s['type_id']} {s['type_name']}")

    except asyncio.TimeoutError:
        print("  TIMEOUT — no response received")
        # Check if we got any data at all
        if collector.rpc_responses:
            print(f"  But collected {len(collector.rpc_responses)} responses:")
            for r in collector.rpc_responses:
                print(f"    req_id={r['request_id']} status=\"{r['status']}\" payload={r['payload_len']}b")
        if collector.type_schemas:
            print(f"  And {len(collector.type_schemas)} type schemas")

    except Exception as e:
        print(f"  ERROR: {e}")

    # Note: GetPerformerLite data arrives via proactive push (0x05/0x03),
    # not as a traditional RPC response. The RPC call may trigger the
    # server to prioritize data for the requested artist.
