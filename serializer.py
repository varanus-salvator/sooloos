"""
Serializer for Sooloos DistributedBroker RPC call arguments.

Builds the binary argument payloads for:
  - GetLocalizedEntityText (biography, review, description)
  - OneBox methods (TopTracks, RecommendedAlbums, SimilarPerformers, etc.)
  - NotifyLongNav (navigation telemetry)

Sooid type prefixes:
    bf 00  — Performer numeric ID (Rovi)
    7a 00  — AllMusic artist ID (MN*)
    79 00  — AllMusic work ID (MW*)
    ae 01  — Binary album/track GUID
    3f 01  — Navigation context (16-byte GUID)
"""

from __future__ import annotations

import os

from .varint import encode_be


def _encode_sooid_performer(rovi_id: str) -> bytes:
    """Encode a Rovi performer ID as a Sooid.

    Format: <total_len> bf 00 <ascii_id>
    """
    id_bytes = rovi_id.encode("ascii")
    total_len = 2 + len(id_bytes)  # bf 00 prefix + id
    return bytes([total_len, 0xBF, 0x00]) + id_bytes


def _encode_sooid_allmusic_artist(allmusic_id: str) -> bytes:
    """Encode an AllMusic artist ID as a Sooid.

    Format: <total_len> 7a 00 <ascii_id>
    Example: MN0000185591 for Arcade Fire
    """
    id_bytes = allmusic_id.encode("ascii")
    total_len = 2 + len(id_bytes)  # 7a 00 prefix + id
    return bytes([total_len, 0x7A, 0x00]) + id_bytes


def _encode_sooid_work(allmusic_id: str) -> bytes:
    """Encode an AllMusic work ID as a Sooid.

    Format: <total_len> 79 00 <ascii_id>
    """
    id_bytes = allmusic_id.encode("ascii")
    total_len = 2 + len(id_bytes)  # 79 00 prefix + id
    return bytes([total_len, 0x79, 0x00]) + id_bytes


def _encode_string_list(strings: list[str]) -> bytes:
    """Encode a list of strings with count prefix.

    Format: <count> (<varint_len> <string>)*
    """
    buf = bytearray()
    buf.append(len(strings))
    for s in strings:
        encoded = s.encode("utf-8")
        buf.append(len(encoded))
        buf.extend(encoded)
    return bytes(buf)


def _build_text_call(sooid: bytes, text_type: str, sources: list[str]) -> bytes:
    """Build GetLocalizedEntityText argument bytes with an arbitrary sooid."""
    buf = bytearray()
    buf.extend(sooid)
    buf.extend(b"\xb6\xe2\x7a")
    tt = text_type.encode("utf-8")
    buf.append(len(tt))
    buf.extend(tt)
    buf.append(0x42)
    buf.extend(_encode_string_list(sources))
    return bytes(buf)


def build_biography_call(
    rovi_performer_id: str,
    sources: list[str],
) -> bytes:
    """Build biography call using a Rovi performer ID (bf 00 sooid)."""
    return _build_text_call(
        _encode_sooid_performer(rovi_performer_id), "biography", sources
    )


def build_biography_call_allmusic(
    allmusic_artist_id: str,
    sources: list[str],
) -> bytes:
    """Build biography call using an AllMusic artist ID (7a 00 sooid).

    Args:
        allmusic_artist_id: AllMusic MN-code (e.g. "MN0000185591").
        sources: List of text source identifiers.
    """
    return _build_text_call(
        _encode_sooid_allmusic_artist(allmusic_artist_id), "biography", sources
    )


def build_review_call(
    allmusic_work_id: str,
    sources: list[str],
) -> bytes:
    """Build the argument bytes for a reviewB GetLocalizedEntityText call.

    Args:
        allmusic_work_id: AllMusic work ID (e.g. "MW0002010991").
        sources: List of text source identifiers.

    Returns:
        Serialized argument bytes.
    """
    buf = bytearray()

    # Sooid? entityId — AllMusic work ID with 79 00 prefix
    buf.extend(_encode_sooid_work(allmusic_work_id))

    # Separator / field ref varint
    buf.extend(b"\xb6\xe2\x7a")

    # String: text type — "review" (length 6)
    text_type = b"review"
    buf.append(len(text_type))
    buf.extend(text_type)

    # Separator byte
    buf.append(0x42)

    # IList<string>: sources
    buf.extend(_encode_string_list(sources))

    return bytes(buf)


# --- OneBox argument builders ---

def _encode_nav_sooid(nav_guid: bytes) -> bytes:
    """Encode a navigation context Sooid: <len=18> 3f 01 <16-byte GUID>."""
    return bytes([18, 0x3F, 0x01]) + nav_guid


def build_onebox_args(slot_ref: int, nav_guid: bytes) -> bytes:
    """Build args for standard 2-arg OneBox methods.

    Used by: TopTracksV2, RecommendedAlbums, NotableBandMembers,
    FeaturedCollaboration, SimilarComposers, NewReleases,
    FeaturedCoveredPerformer, ComposerTopConductors, ComposerTopPerformers,
    AlbumNewReleases, AlbumMoreFromArtist, AlbumMoreFromCollaborators,
    SimilarAlbums, MoreFromGenre.

    Args:
        slot_ref: BE varint reference to a PerformerLite/AlbumLite object.
        nav_guid: 16-byte navigation context GUID.
    """
    return encode_be(slot_ref) + _encode_nav_sooid(nav_guid)


def build_onebox_localized_args(
    slot_ref: int, nav_guid: bytes, language: str = "en"
) -> bytes:
    """Build args for localized OneBox methods (3 args: entity, sooid, string).

    Used by: HeydayAlbumsLocalized, PerformerAlsoFromLocalized.
    """
    buf = bytearray()
    buf.extend(encode_be(slot_ref))
    buf.extend(_encode_nav_sooid(nav_guid))
    lang_bytes = language.encode("utf-8")
    buf.extend(encode_be(len(lang_bytes)))
    buf.extend(lang_bytes)
    return bytes(buf)


def build_onebox_similar_performers_args(
    slot_ref: int, nav_guid: bytes, languages: list[str] | None = None
) -> bytes:
    """Build args for SimilarPerformers/AlbumSimilarPerformers (3 args: entity, sooid, IList<string>).

    The language list filters results by preferred languages.
    """
    if languages is None:
        languages = ["en"]
    buf = bytearray()
    buf.extend(encode_be(slot_ref))
    buf.extend(_encode_nav_sooid(nav_guid))
    buf.extend(_encode_string_list(languages))
    return bytes(buf)


def build_notify_long_nav_args(
    entity_type: str, rovi_id: str, nav_guid: bytes | None = None
) -> bytes:
    """Build args for NotifyLongNav fire-and-forget.

    Args:
        entity_type: "performer" or "album".
        rovi_id: Rovi performer/album ID.
        nav_guid: 16-byte nav context GUID (random if not given).
    """
    if nav_guid is None:
        nav_guid = os.urandom(16)

    buf = bytearray()
    # Arg 1: NavContext Sooid
    buf.extend(_encode_nav_sooid(nav_guid))
    # Arg 2: entity type string
    et = entity_type.encode("utf-8")
    buf.extend(encode_be(len(et)))
    buf.extend(et)
    # Arg 3: entity Sooid (bf00 for performer)
    buf.extend(_encode_sooid_performer(rovi_id))
    return bytes(buf)
