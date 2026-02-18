"""Tests for the RPC call serializer."""

from pathlib import Path

import pytest

from sooloos.serializer import (
    build_biography_call,
    build_review_call,
    _encode_sooid_performer,
    _encode_sooid_work,
)

CAPTURED = Path(__file__).parent.parent.parent / "bridge" / "captured-messages"


class TestSooidEncoding:
    def test_performer_sooid(self):
        result = _encode_sooid_performer("760316")
        # Expected: 08 bf 00 37 36 30 33 31 36
        assert result == bytes([0x08, 0xBF, 0x00]) + b"760316"

    def test_work_sooid(self):
        result = _encode_sooid_work("MW0002010991")
        # Expected: 0e 79 00 + "MW0002010991"
        assert result == bytes([0x0E, 0x79, 0x00]) + b"MW0002010991"


class TestBuildBiographyCall:
    def test_produces_bytes(self):
        args = build_biography_call("760316", ["Wikipedia:en", "Rovi-artists:en"])
        assert isinstance(args, bytes)
        assert len(args) > 0

    def test_contains_performer_id(self):
        args = build_biography_call("760316", ["Wikipedia:en"])
        assert b"760316" in args

    def test_contains_biography_text_type(self):
        args = build_biography_call("760316", ["Wikipedia:en"])
        assert b"biography" in args

    def test_contains_sources(self):
        sources = ["Rovi-albums:en", "Wikipedia:en", "Rovi-artists:en"]
        args = build_biography_call("760316", sources)
        for s in sources:
            assert s.encode() in args

    @pytest.mark.skipif(
        not (CAPTURED / "get-localized-text-2.bin").exists(),
        reason="Captured data not available",
    )
    def test_matches_captured_args(self):
        """Compare our serialized args against the captured call."""
        captured = (CAPTURED / "get-localized-text-2.bin").read_bytes()
        # Captured call: 43 05 5d 82 3e 85 38 <args>
        # Skip the header to get just the args
        # Header: 43 (1) + req_id varint (1) + payload_len varint (1) +
        #         method_marker (2) + schema_ref (2) = 7 bytes
        captured_args = captured[7:]

        sources = [
            "Rovi-albums:en",
            "Wikipedia:en",
            "Rovi-artists:en",
            "Rovi-compositions:en",
        ]
        our_args = build_biography_call("760316", sources)

        assert our_args == captured_args


class TestBuildReviewCall:
    def test_contains_work_id(self):
        args = build_review_call("MW0002010991", ["Rovi-albums:en"])
        assert b"MW0002010991" in args

    def test_contains_review_text_type(self):
        args = build_review_call("MW0002010991", ["Rovi-albums:en"])
        assert b"review" in args
