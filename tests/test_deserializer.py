"""Tests for the binary deserializer against captured data."""

from pathlib import Path

import pytest

from sooloos.deserializer import (
    parse_localized_description_container,
    read_string,
)
from sooloos.varint import encode_be

CAPTURED = Path(__file__).parent.parent.parent / "bridge" / "captured-messages"


class TestReadString:
    def test_short_string(self):
        data = bytes([9]) + b"Wikipedia"
        s, consumed = read_string(data, 0)
        assert s == "Wikipedia"
        assert consumed == 10  # 1 (varint) + 9 (string)

    def test_empty_string(self):
        data = bytes([0])
        s, consumed = read_string(data, 0)
        assert s == ""
        assert consumed == 1

    def test_with_offset(self):
        data = b"\x00\x00" + bytes([2]) + b"en"
        s, consumed = read_string(data, 2)
        assert s == "en"
        assert consumed == 3

    def test_multibyte_varint_length(self):
        # Simulate a 200-byte string
        text = b"x" * 200
        length_varint = encode_be(200)
        data = length_varint + text
        s, consumed = read_string(data, 0)
        assert s == "x" * 200
        assert consumed == len(length_varint) + 200


class TestParseLiveBiography:
    """Parse the live-captured Arcade Fire biography response."""

    @pytest.fixture
    def bio_data(self):
        f = CAPTURED / "live-response-biography.bin"
        if not f.exists():
            pytest.skip("live-response-biography.bin not available")
        return f.read_bytes()

    def test_finds_two_blobs(self, bio_data):
        result = parse_localized_description_container(bio_data)
        assert len(result.blobs) == 2

    def test_wikipedia_blob(self, bio_data):
        result = parse_localized_description_container(bio_data)
        wiki = result.blobs[0]
        assert wiki.source == "Wikipedia"
        assert wiki.language == "en"
        assert wiki.text.startswith("Arcade Fire is a Canadian indie rock band")
        assert "[Win Butler](5451102)" in wiki.text
        assert wiki.source_url == "https://en.wikipedia.org/wiki/Arcade_Fire"
        assert wiki.author is None

    def test_rovi_blob(self, bio_data):
        result = parse_localized_description_container(bio_data)
        rovi = result.blobs[1]
        assert rovi.source == "Rovi-artists"
        assert rovi.language == "en"
        assert rovi.text.startswith("With their interactive live performances")
        assert rovi.author == "Andrew Leahey"
        assert rovi.source_url is None

    def test_text_lengths(self, bio_data):
        result = parse_localized_description_container(bio_data)
        # Wikipedia text is ~38KB (UTF-8 byte length 38039)
        assert len(result.blobs[0].text) > 30000
        # Rovi text is ~7KB
        assert len(result.blobs[1].text) > 5000

    def test_inline_links(self, bio_data):
        """The text contains inline links like [Artist](numericId)."""
        result = parse_localized_description_container(bio_data)
        text = result.blobs[0].text
        # Known artist links from the Wikipedia article
        assert "[Régine Chassagne](5451614)" in text
        assert "[Funeral](1221542)" in text
        assert "[Neon Bible](1231014)" in text
        assert "[David Bowie](65658)" in text

    def test_image_urls(self, bio_data):
        """Wikipedia text contains image markdown."""
        result = parse_localized_description_container(bio_data)
        text = result.blobs[0].text
        assert "![" in text
        assert "wikipedia.org/wiki/Special:Redirect/file/" in text
