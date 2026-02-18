"""
Roon Core discovery via SOOD (Simple Object and Options Discovery).

SOOD is a UDP multicast protocol on port 9003, group 239.255.90.90.
Message format:
    "SOOD" <version:1> <type:1> [<name_len:1> <name> <value_len:2BE> <value>]...

The Roon extension API uses service_id 00720724-5143-4a9b-abac-0e50cba674bb,
which returns http_port (WebSocket/Moo API).

The binary protocol port is NOT directly advertised via SOOD and must be
discovered separately (see discover_binary_port).
"""

from __future__ import annotations

import asyncio
import logging
import socket
import struct
from dataclasses import dataclass

log = logging.getLogger(__name__)

SOOD_PORT = 9003
SOOD_MULTICAST = "239.255.90.90"
SOOD_MAGIC = b"SOOD"
SOOD_VERSION = 2
ROON_SERVICE_ID = "00720724-5143-4a9b-abac-0e50cba674bb"


@dataclass
class RoonCore:
    """Discovered Roon Core instance."""

    host: str
    http_port: int
    unique_id: str
    service_id: str
    binary_port: int | None = None
    all_props: dict[str, str] | None = None


def _parse_sood_response(data: bytes) -> dict[str, str] | None:
    """Parse a SOOD response packet into key-value pairs."""
    if len(data) < 6 or data[:4] != SOOD_MAGIC:
        return None
    version = data[4]
    msg_type = chr(data[5])
    if msg_type != "R":  # only interested in responses
        return None

    props = {}
    pos = 6
    while pos < len(data):
        if pos >= len(data):
            break
        name_len = data[pos]
        pos += 1
        if pos + name_len > len(data):
            break
        name = data[pos : pos + name_len].decode("utf-8", errors="replace")
        pos += name_len
        if pos + 2 > len(data):
            break
        value_len = struct.unpack(">H", data[pos : pos + 2])[0]
        pos += 2
        if pos + value_len > len(data):
            break
        value = data[pos : pos + value_len].decode("utf-8", errors="replace")
        pos += value_len
        props[name] = value

    return props


def _build_sood_query(service_id: str) -> bytes:
    """Build a SOOD query packet."""
    buf = bytearray(SOOD_MAGIC)
    buf.append(SOOD_VERSION)
    buf.append(ord("Q"))

    key = b"query_service_id"
    val = service_id.encode("utf-8")
    buf.append(len(key))
    buf.extend(key)
    buf.extend(struct.pack(">H", len(val)))
    buf.extend(val)

    key = b"_tid"
    val = b"1"
    buf.append(len(key))
    buf.extend(key)
    buf.extend(struct.pack(">H", len(val)))
    buf.extend(val)

    return bytes(buf)


async def discover_cores(timeout: float = 5.0) -> list[RoonCore]:
    """Discover Roon Cores on the local network via SOOD multicast.

    Returns a list of discovered cores with their connection details.
    """
    cores: dict[str, RoonCore] = {}
    query = _build_sood_query(ROON_SERVICE_ID)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.settimeout(0.1)

    # Send query to multicast group AND broadcast
    try:
        sock.sendto(query, (SOOD_MULTICAST, SOOD_PORT))
        sock.sendto(query, ("255.255.255.255", SOOD_PORT))
    except OSError as e:
        log.warning("SOOD send failed: %s", e)

    # Listen for responses
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        try:
            data, addr = sock.recvfrom(4096)
        except socket.timeout:
            await asyncio.sleep(0.1)
            continue

        props = _parse_sood_response(data)
        if not props:
            continue

        unique_id = props.get("unique_id", "")
        http_port = int(props.get("http_port", "0"))
        service_id = props.get("service_id", "")

        if unique_id and http_port:
            cores[unique_id] = RoonCore(
                host=addr[0],
                http_port=http_port,
                unique_id=unique_id,
                service_id=service_id,
                all_props=props,
            )
            log.info("Discovered core: %s at %s:%d", unique_id, addr[0], http_port)

    sock.close()
    return list(cores.values())


async def discover_binary_port(
    host: str, http_port: int, *, timeout: float = 2.0
) -> int | None:
    """Discover the binary protocol port for a Roon Core.

    Strategy: try connecting with ROON handshake on candidate ports.
    The binary port is often http_port + 2 but this is not guaranteed.

    Args:
        host: Core IP address.
        http_port: Known HTTP/WebSocket port (from SOOD discovery).
        timeout: Connection timeout per port attempt.

    Returns:
        The binary protocol port, or None if not found.
    """
    # Candidate ports: offset from http_port, and common values
    candidates = [
        http_port + 2,    # most common: 9330 → 9332
        http_port + 1,
        http_port + 3,
        http_port + 4,
        9332,             # fallback to known default
    ]
    # Deduplicate while preserving order
    seen = set()
    unique_candidates = []
    for p in candidates:
        if p not in seen:
            seen.add(p)
            unique_candidates.append(p)

    for port in unique_candidates:
        if await _probe_binary_port(host, port, timeout=timeout):
            log.info("Found binary protocol on %s:%d", host, port)
            return port

    log.warning("Could not find binary protocol port on %s", host)
    return None


async def _probe_binary_port(host: str, port: int, *, timeout: float = 2.0) -> bool:
    """Probe a port to check if it speaks the ROON binary protocol.

    Sends a minimal handshake and checks if the server responds
    with "ROON" magic bytes.
    """
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError):
        return False

    try:
        # Send minimal probe: ROON magic + version + dummy data
        # The server should respond with ROON\x01\x80 or similar
        probe = b"ROON\x01\x04" + b"\x00" * 32  # dummy broker IDs
        writer.write(probe)
        await writer.drain()

        # Read response
        try:
            data = await asyncio.wait_for(reader.read(6), timeout=timeout)
        except asyncio.TimeoutError:
            return False

        return len(data) >= 4 and data[:4] == b"ROON"

    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
