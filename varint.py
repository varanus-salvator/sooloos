"""
Varint encoding for the Sooloos DistributedBroker protocol.

The protocol uses two distinct varint encodings, both using 7 data bits
per byte with the MSB as continuation flag (1 = more bytes follow):

Little-Endian (LE) varint — standard Protocol Buffers encoding:
    First byte contains the least significant 7 bits.
    Used in the message framing layer: RPC call headers (0x43),
    response headers (0xc0), schema type references.

Big-Endian (BE) varint — Sooloos serialization encoding:
    First byte contains the most significant 7 bits.
    Used in the data serialization layer: string lengths,
    object sizes, field values within serialized .NET objects.

Example for value 38039:
    LE bytes: 97 a9 02  (0x17 | 0x29<<7 | 0x02<<14 → standard protobuf)
    BE bytes: 82 a9 17  (0x02<<14 | 0x29<<7 | 0x17 → MSB-first)

Both encodings agree for single-byte values (0-127).
"""

from __future__ import annotations


def decode_le(data: bytes | bytearray | memoryview, offset: int = 0) -> tuple[int, int]:
    """Decode a Little-Endian varint (protobuf-style).

    Returns (value, bytes_consumed).
    Raises ValueError if the buffer is too short.
    """
    result = 0
    shift = 0
    for i in range(10):
        if offset + i >= len(data):
            raise ValueError(f"varint truncated at offset {offset}")
        b = data[offset + i]
        result |= (b & 0x7F) << shift
        shift += 7
        if (b & 0x80) == 0:
            return result, i + 1
    raise ValueError(f"varint too long at offset {offset}")


def encode_le(value: int) -> bytes:
    """Encode a value as Little-Endian varint (protobuf-style)."""
    if value < 0:
        raise ValueError("varint value must be non-negative")
    buf = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            b |= 0x80
        buf.append(b)
        if not value:
            break
    return bytes(buf)


def decode_be(data: bytes | bytearray | memoryview, offset: int = 0) -> tuple[int, int]:
    """Decode a Big-Endian varint (Sooloos serialization-style).

    First byte contains the most significant bits.
    Returns (value, bytes_consumed).
    Raises ValueError if the buffer is too short.
    """
    groups: list[int] = []
    for i in range(10):
        if offset + i >= len(data):
            raise ValueError(f"varint truncated at offset {offset}")
        b = data[offset + i]
        groups.append(b & 0x7F)
        if (b & 0x80) == 0:
            # Reverse: groups[0]=MSB, groups[-1]=LSB
            result = 0
            for j, g in enumerate(reversed(groups)):
                result |= g << (j * 7)
            return result, i + 1
    raise ValueError(f"varint too long at offset {offset}")


def encode_be(value: int) -> bytes:
    """Encode a value as Big-Endian varint (Sooloos serialization-style)."""
    if value < 0:
        raise ValueError("varint value must be non-negative")
    if value == 0:
        return b"\x00"
    # Collect 7-bit groups, LSB first
    groups: list[int] = []
    v = value
    while v:
        groups.append(v & 0x7F)
        v >>= 7
    # Output MSB first: groups[-1] is most significant
    buf = bytearray()
    for i in range(len(groups) - 1, -1, -1):
        b = groups[i]
        if i > 0:  # continuation for all except last byte
            b |= 0x80
        buf.append(b)
    return bytes(buf)
