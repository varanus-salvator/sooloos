"""Tests for varint encoding/decoding."""

from sooloos.varint import decode_be, decode_le, encode_be, encode_le


class TestVarintLE:
    """Standard protobuf-style Little-Endian varint."""

    def test_single_byte(self):
        for v in (0, 1, 42, 127):
            assert decode_le(encode_le(v))[0] == v

    def test_two_bytes(self):
        assert decode_le(bytes([0x85, 0x38]))[0] == 7173
        assert decode_le(bytes([0x84, 0x77]))[0] == 15236
        assert decode_le(bytes([0x82, 0x3E]))[0] == 7938

    def test_roundtrip(self):
        values = [0, 1, 127, 128, 255, 300, 7173, 15236, 38039, 100000]
        for v in values:
            encoded = encode_le(v)
            decoded, consumed = decode_le(encoded)
            assert decoded == v
            assert consumed == len(encoded)

    def test_known_protocol_values(self):
        """Schema type references from the protocol."""
        assert encode_le(7173) == bytes([0x85, 0x38])
        assert encode_le(15236) == bytes([0x84, 0x77])
        assert encode_le(7938) == bytes([0x82, 0x3E])


class TestVarintBE:
    """Sooloos serialization-style Big-Endian varint."""

    def test_single_byte(self):
        for v in (0, 1, 42, 127):
            assert decode_be(encode_be(v))[0] == v

    def test_two_bytes(self):
        # 7043 = blob 2 text length
        assert decode_be(bytes([0xB7, 0x03]))[0] == 7043

    def test_three_bytes(self):
        # 38039 = blob 1 text length
        assert decode_be(bytes([0x82, 0xA9, 0x17]))[0] == 38039
        # 38102 = blob 1 total size
        assert decode_be(bytes([0x82, 0xA9, 0x56]))[0] == 38102

    def test_roundtrip(self):
        values = [0, 1, 127, 128, 255, 439, 2985, 7043, 7080, 38039, 38102, 100000]
        for v in values:
            encoded = encode_be(v)
            decoded, consumed = decode_be(encoded)
            assert decoded == v, f"roundtrip failed for {v}: got {decoded}"
            assert consumed == len(encoded)

    def test_known_blob_values(self):
        """Verified against captured biography response."""
        assert encode_be(38039) == bytes([0x82, 0xA9, 0x17])
        assert encode_be(7043) == bytes([0xB7, 0x03])
        assert encode_be(38102) == bytes([0x82, 0xA9, 0x56])
        assert encode_be(7080) == bytes([0xB7, 0x28])

    def test_le_be_differ_for_multibyte(self):
        """LE and BE produce different bytes for values > 127."""
        v = 7043
        le = encode_le(v)
        be = encode_be(v)
        assert le != be
        # LE: 83 37, BE: b7 03
        assert le == bytes([0x83, 0x37])
        assert be == bytes([0xB7, 0x03])

    def test_le_be_agree_for_single_byte(self):
        """LE and BE produce identical bytes for values <= 127."""
        for v in range(128):
            assert encode_le(v) == encode_be(v)
