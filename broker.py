"""
High-level Sooloos DistributedBroker client.

Provides a clean API for fetching artist biographies, album reviews,
and OneBox artist/album page data from Roon Core's native binary protocol.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from .connection import SooloosConnection, MSG_SHORT_ACK, MSG_DATA
from .deserializer import (
    LocalizedDescriptionContainer,
    parse_localized_description_container,
)
from .proactive_decoder import (
    decode_proactive_content,
    DecodedObject,
    PERFORMER_LITE_TYPE_ID,
    ALBUM_LITE_TYPE_ID,
    TRACK_LITE_TYPE_ID,
)
from .serializer import (
    build_biography_call,
    build_biography_call_allmusic,
    build_notify_long_nav_args,
    build_onebox_args,
    build_onebox_localized_args,
    build_onebox_similar_performers_args,
)
from .varint import encode_be, encode_le

log = logging.getLogger(__name__)

# Schema type references for RPC methods
SCHEMA_REF_GET_LOCALIZED_ENTITY_TEXT = 7173  # Biography, review, description
SCHEMA_REF_GET_PERFORMER_LITE = 15236        # Fetch PerformerLite by ID
SCHEMA_REF_NOTIFY_LONG_NAV = 2181            # Navigation telemetry

# OneBox schema refs (performer page)
# These map to sections of Roon's performer detail page and return
# PartialList<T> responses with Lite entity objects.
ONEBOX_TOP_TRACKS = 1156                   # → PartialList<TrackLite>
ONEBOX_RECOMMENDED_ALBUMS = 15875          # → PartialList<AlbumLite>
ONEBOX_SIMILAR_PERFORMERS = 15235          # → PartialList<PerformerLite>
ONEBOX_NEW_RELEASES = 15747                # → PartialList<AlbumLite>
ONEBOX_NOTABLE_BAND_MEMBERS = 900          # → PartialList<PerformerLite>  (Performer.Members)
ONEBOX_FEATURED_COLLABORATION = 772        # → PartialList<PerformerLite>  (Performer.CollaboratorWith)
ONEBOX_COMPOSER_WORKS_BY_FORM = 260        # → Compositions grouped by Form
ONEBOX_HEYDAY_ALBUMS = 5893                # → PartialList<AlbumLite>  (localized)
ONEBOX_FEATURED_COVERED_PERFORMER = 644    # → PartialList<PerformerLite>
ONEBOX_SIMILAR_COMPOSERS = 15363           # → PartialList<PerformerLite>  (Performer.ComposerSimilarTo)
ONEBOX_COMPOSER_TOP_CONDUCTORS = 16131     # → PartialList<PerformerLite>  (Credit: Conductor)
ONEBOX_COMPOSER_TOP_PERFORMERS = 16003     # → PartialList<PerformerLite>  (Credit: Performer)
ONEBOX_ALSO_FROM = 516                     # → PartialList<AlbumLite>  (localized)

# OneBox schema refs (album page)
ONEBOX_ALBUM_NEW_RELEASES = 1796           # → PartialList<AlbumLite>
ONEBOX_ALBUM_MORE_FROM_ARTIST = 1540       # → PartialList<AlbumLite>
ONEBOX_ALBUM_MORE_FROM_COLLABORATORS = 1924  # → PartialList<AlbumLite>
ONEBOX_SIMILAR_ALBUMS = 1284               # → PartialList<AlbumLite>
ONEBOX_ALBUM_SIMILAR_PERFORMERS = 15619    # → PartialList<PerformerLite>
ONEBOX_MORE_FROM_GENRE = 2052              # → PartialList<AlbumLite>

# Standard performer page OneBox methods (2-arg: slot_ref + nav_sooid)
_PERFORMER_ONEBOX_STANDARD = [
    ONEBOX_TOP_TRACKS,
    ONEBOX_RECOMMENDED_ALBUMS,
    ONEBOX_NEW_RELEASES,
    ONEBOX_NOTABLE_BAND_MEMBERS,
    ONEBOX_FEATURED_COLLABORATION,
    ONEBOX_SIMILAR_COMPOSERS,
    ONEBOX_FEATURED_COVERED_PERFORMER,
    ONEBOX_COMPOSER_TOP_CONDUCTORS,
    ONEBOX_COMPOSER_TOP_PERFORMERS,
    ONEBOX_COMPOSER_WORKS_BY_FORM,
]

# Localized performer OneBox methods (3-arg: slot_ref + nav_sooid + language)
_PERFORMER_ONEBOX_LOCALIZED = [
    ONEBOX_HEYDAY_ALBUMS,
    ONEBOX_ALSO_FROM,
]


@dataclass
class ProactiveTracker:
    """Tracks proactive data from the server.

    Builds a registry of performer names → slot_refs from incoming
    PerformerLite objects (pushed during track transitions).
    """
    slot_to_type: dict[int, int] = field(default_factory=dict)
    slot_to_name: dict[int, str] = field(default_factory=dict)
    # Performer name (lowercase) → slot_ref for GetPersistentPerformerId
    name_to_slot: dict[str, int] = field(default_factory=dict)
    # Track title (lowercase) → slot_ref for GetLyrics
    track_to_slot: dict[str, int] = field(default_factory=dict)
    track_slot_to_name: dict[int, str] = field(default_factory=dict)
    objects: list[DecodedObject] = field(default_factory=list)
    count: int = 0

    # Type IDs for library objects (from proactive_decoder constants)
    TYPE_PERFORMER_LITE = PERFORMER_LITE_TYPE_ID
    TYPE_ALBUM_LITE = ALBUM_LITE_TYPE_ID
    TYPE_TRACK_LITE = TRACK_LITE_TYPE_ID

    def on_proactive(self, msg_type: int, content: bytes) -> None:
        """Process a proactive message (0x05 or 0x03)."""
        self.count += 1
        try:
            obj = decode_proactive_content(content)
            self.objects.append(obj)
            if obj.type_id:
                self.slot_to_type[obj.slot_ref] = obj.type_id

            # Log library-relevant types
            if obj.type_id in (self.TYPE_PERFORMER_LITE, self.TYPE_ALBUM_LITE,
                               self.TYPE_TRACK_LITE):
                strings = [f for f in obj.fields if isinstance(f.value, str)]
                names = ', '.join(f'{f.tag}={f.value!r}' for f in strings[:3])
                log.info("Proactive %s slot=%d: %s",
                         {self.TYPE_PERFORMER_LITE: 'PerformerLite',
                          self.TYPE_ALBUM_LITE: 'AlbumLite',
                          self.TYPE_TRACK_LITE: 'TrackLite'}.get(obj.type_id),
                         obj.slot_ref, names)

            # Track performer names from PerformerLite.Name
            if obj.type_id == self.TYPE_PERFORMER_LITE:
                name = obj.get("Name")
                if isinstance(name, str) and name.strip():
                    name = name.strip()
                    self.slot_to_name[obj.slot_ref] = name
                    self.name_to_slot[name.lower()] = obj.slot_ref
                    log.info("Tracked performer: %r → slot %d",
                             name, obj.slot_ref)

            # Track track titles from TrackLite.Title
            elif obj.type_id == self.TYPE_TRACK_LITE:
                title = obj.get("Title")
                if isinstance(title, str) and title.strip():
                    title = title.strip()
                    self.track_slot_to_name[obj.slot_ref] = title
                    self.track_to_slot[title.lower()] = obj.slot_ref
                    log.info("Tracked track: %r → slot %d",
                             title, obj.slot_ref)

            # Track album artist from AlbumLite.PerformedBy (or Title)
            elif obj.type_id == self.TYPE_ALBUM_LITE:
                display = obj.get("PerformedBy") or obj.get("Title")
                if isinstance(display, str) and display.strip():
                    self.slot_to_name[obj.slot_ref] = display.strip()
        except Exception as e:
            log.debug("Proactive decode error: %s (content[:20]=%s)",
                      e, content[:20].hex())

    def get_performer_slot(self, artist_name: str) -> int | None:
        """Find a performer's slot_ref by name (case-insensitive).

        Handles multi-artist strings like "Artist A / Artist B / Artist C"
        by trying each part individually.
        """
        import unicodedata
        import re

        def _normalize(s: str) -> str:
            s = unicodedata.normalize("NFKC", s).strip().lower()
            return re.sub(r"[\u2010-\u2015\u2212]", "-", s)

        def _find(key: str) -> int | None:
            if key in self.name_to_slot:
                return self.name_to_slot[key]
            for stored_name, slot in self.name_to_slot.items():
                if _normalize(stored_name) == key:
                    return slot
            return None

        # Try full string first
        key = _normalize(artist_name)
        result = _find(key)
        if result is not None:
            return result

        # Split on " / " and try each part (Roon multi-artist credit format)
        if " / " in artist_name:
            for part in artist_name.split(" / "):
                result = _find(_normalize(part))
                if result is not None:
                    return result

        return None


class SooloosBroker:
    """High-level client for Roon's native binary protocol.

    Usage:
        broker = SooloosBroker(host="<core-ip>", port=9332,
                               core_id="<core-uuid>")
        await broker.connect()
        bio = await broker.get_artist_biography("760316")
        print(bio.blobs[0].text)
        await broker.close()
    """

    def __init__(
        self,
        host: str,
        port: int,
        core_id: str,
        data_dir: str | Path | None = None,
    ):
        self.conn = SooloosConnection(host=host, port=port, core_id=core_id)
        self.tracker = ProactiveTracker()

        # Wire up proactive data tracking
        self.conn.on_proactive = self.tracker.on_proactive

        # Legacy raw data collection for biography responses
        self.conn._on_data = self._on_raw_data
        self._all_data = bytearray()
        self._collecting_for: int | None = None

    async def connect(self) -> None:
        """Connect to the Roon Core and register RPC methods."""
        await self.conn.connect()

    async def close(self) -> None:
        """Close the connection."""
        await self.conn.close()

    # --- Performer ID Resolution (Roon-native) ---

    SCHEMA_REF_GET_PERSISTENT_PERFORMER_ID = 13828

    # Sooid type prefixes for external IDs (per Roon metadata model)
    SOOID_ROVI = b"\xbf\x00"       # Rovi performer ID (digits)
    SOOID_ALLMUSIC = b"\x7a\x00"   # AllMusic artist MN-code
    SOOID_ALLMUSIC_WORK = b"\x79\x00"  # AllMusic work MW-code
    SOOID_TIDAL = b"\xa7\x00"      # Tidal artist/album/track ID
    SOOID_QOBUZ = b"\xc9\x00"      # Qobuz artist/album/track ID
    SOOID_KKBOX = b"\xcb\x00"      # KKBox artist/album/track ID

    async def get_performer_external_ids(
        self, slot_ref: int, *, timeout: float = 10.0
    ) -> dict[str, str]:
        """Get a performer's external IDs via GetPersistentPerformerId.

        Returns dict with keys like 'rovi', 'allmusic', 'tidal', 'qobuz'.
        """
        method_marker = encode_le(7938)
        schema_bytes = encode_le(self.SCHEMA_REF_GET_PERSISTENT_PERFORMER_ID)
        args = encode_be(slot_ref)
        payload = method_marker + schema_bytes + args

        request_id = self.conn._next_request_id
        self.conn._next_request_id += 1
        header = (
            bytes([0x43])
            + encode_be(request_id)
            + encode_be(len(payload))
        )
        msg = header + payload

        self._all_data = bytearray()
        self._data_event = asyncio.Event()
        self._collecting_for = request_id
        self.conn._writer.write(msg)
        await self.conn._writer.drain()
        log.debug(">> GetPersistentPerformerId req=%d slot=%d", request_id, slot_ref)

        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            self._data_event.clear()
            try:
                await asyncio.wait_for(self._data_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                if self._all_data:
                    break

        data = bytes(self._all_data)
        self._collecting_for = None

        if not data:
            return {}

        ids = {}
        for prefix, name in [
            (self.SOOID_ROVI, "rovi"),
            (self.SOOID_ALLMUSIC, "allmusic"),
            (self.SOOID_TIDAL, "tidal"),
            (self.SOOID_QOBUZ, "qobuz"),
            (self.SOOID_KKBOX, "kkbox"),
        ]:
            idx = data.find(prefix)
            if idx >= 0:
                # Extract alphanumeric ID after the 2-byte prefix
                chunk = data[idx + 2 : idx + 30]
                ext_id = ""
                for b in chunk:
                    if (0x30 <= b <= 0x39) or (0x41 <= b <= 0x5A) or (0x61 <= b <= 0x7A):
                        ext_id += chr(b)
                    else:
                        break
                if ext_id:
                    ids[name] = ext_id

        if ids:
            log.info("GetPersistentPerformerId slot=%d → %s", slot_ref, ids)
        else:
            log.warning("GetPersistentPerformerId slot=%d → no external IDs "
                        "(response %d bytes)", slot_ref, len(data))

        return ids

    async def get_performer_rovi_id(
        self, slot_ref: int, *, timeout: float = 10.0
    ) -> str | None:
        """Get a performer's Rovi ID (convenience wrapper)."""
        ids = await self.get_performer_external_ids(slot_ref, timeout=timeout)
        return ids.get("rovi")

    async def resolve_performer_biography(
        self, artist_name: str, *, timeout: float = 15.0
    ) -> LocalizedDescriptionContainer:
        """Fetch biography using Roon-native performer resolution.

        1. Find performer slot_ref from proactive data (track transitions)
        2. Call GetPersistentPerformerId → external IDs
        3. Call GetLocalizedEntityText → biography (Rovi or AllMusic)
        """
        slot = self.tracker.get_performer_slot(artist_name)
        if slot is None:
            log.info("No performer slot for '%s' in proactive data", artist_name)
            return LocalizedDescriptionContainer()

        ids = await self.get_performer_external_ids(slot, timeout=10.0)
        if not ids:
            log.warning("No external IDs for '%s' (slot=%d)", artist_name, slot)
            return LocalizedDescriptionContainer()

        # Prefer Rovi ID, fall back to AllMusic
        if "rovi" in ids:
            log.info("Resolved '%s' → slot=%d → rovi:%s", artist_name, slot, ids["rovi"])
            return await self.get_artist_biography(ids["rovi"], timeout=timeout)
        elif "allmusic" in ids:
            log.info("Resolved '%s' → slot=%d → allmusic:%s", artist_name, slot, ids["allmusic"])
            return await self.get_biography_by_allmusic_id(ids["allmusic"], timeout=timeout)

        log.warning("No Rovi/AllMusic ID for '%s' (has: %s)", artist_name, list(ids.keys()))
        return LocalizedDescriptionContainer()

    # --- Biography / Review API ---

    async def get_artist_biography(
        self,
        rovi_performer_id: str,
        *,
        sources: list[str] | None = None,
        timeout: float = 15.0,
    ) -> LocalizedDescriptionContainer:
        """Fetch an artist biography by Rovi performer ID."""
        if sources is None:
            sources = [
                "Rovi-albums:en",
                "Wikipedia:en",
                "Rovi-artists:en",
                "Rovi-compositions:en",
            ]

        args = build_biography_call(rovi_performer_id, sources)
        return await self._send_text_call(args, timeout=timeout)

    async def get_biography_by_allmusic_id(
        self,
        allmusic_artist_id: str,
        *,
        sources: list[str] | None = None,
        timeout: float = 15.0,
    ) -> LocalizedDescriptionContainer:
        """Fetch an artist biography by AllMusic artist ID (MN-code)."""
        if sources is None:
            sources = [
                "Rovi-albums:en",
                "Wikipedia:en",
                "Rovi-artists:en",
                "Rovi-compositions:en",
            ]

        args = build_biography_call_allmusic(allmusic_artist_id, sources)
        return await self._send_text_call(args, timeout=timeout)

    async def get_album_review(
        self,
        allmusic_work_id: str,
        *,
        sources: list[str] | None = None,
        timeout: float = 15.0,
    ) -> LocalizedDescriptionContainer:
        """Fetch an album review by AllMusic work ID."""
        from .serializer import build_review_call

        if sources is None:
            sources = [
                "Rovi-albums:en",
                "Wikipedia:en",
                "Rovi-artists:en",
                "Rovi-compositions:en",
            ]

        args = build_review_call(allmusic_work_id, sources)
        return await self._send_text_call(args, timeout=timeout)

    # --- Lyrics API ---

    SCHEMA_REF_GET_LYRICS = 10372

    @dataclass
    class LyricsResult:
        text: str = ""
        lrc: str = ""
        author: str = ""
        publisher: str = ""

    async def get_lyrics(
        self, track_slot: int, *, timeout: float = 10.0
    ) -> LyricsResult:
        """Fetch lyrics for a track by its slot_ref.

        Returns a LyricsResult with text (plain), lrc (timed), author, publisher.
        """
        args = encode_be(track_slot)
        try:
            data = await self.conn.send_rpc_call(
                self.SCHEMA_REF_GET_LYRICS, args, timeout=timeout
            )
        except asyncio.TimeoutError:
            return self.LyricsResult()

        if not data:
            return self.LyricsResult()

        # Parse strings from the response.
        # Lyrics object fields: LyricsSooid(0x0d), Text(0x14), LRC(0x14),
        # Author(0x14), Publisher(0x14).
        # We extract all strings in order — they appear after the status string.
        from .varint import decode_be
        strings = []
        pos = 0
        while pos < len(data):
            b = data[pos]
            if b == 0x14 or (pos > 0 and 0x01 <= b <= 0x7f):
                pass
            # Look for BE-varint length-prefixed UTF-8 strings
            try:
                slen, next_pos = decode_be(data, pos)
                if 2 < slen < 100000 and next_pos + slen <= len(data):
                    candidate = data[next_pos:next_pos + slen]
                    try:
                        text = candidate.decode("utf-8")
                        # Filter: must have mostly printable chars
                        printable = sum(1 for c in text if c.isprintable() or c in '\n\r\t')
                        if printable > len(text) * 0.8 and len(text) > 3:
                            strings.append(text)
                            pos = next_pos + slen
                            continue
                    except UnicodeDecodeError:
                        pass
            except (IndexError, ValueError):
                pass
            pos += 1

        # First string is usually "Success", then Text, LRC, Author, Publisher
        result = self.LyricsResult()
        # Skip status strings
        content_strings = [s for s in strings if s not in ("Success", "Failure")]

        if len(content_strings) >= 1:
            result.text = content_strings[0]
        if len(content_strings) >= 2:
            result.lrc = content_strings[1]
        if len(content_strings) >= 3:
            result.author = content_strings[2]
        if len(content_strings) >= 4:
            result.publisher = content_strings[3]

        return result

    def get_track_slot(self, track_title: str) -> int | None:
        """Find a track's slot_ref by title (case-insensitive)."""
        key = track_title.strip().lower()
        if key in self.tracker.track_to_slot:
            return self.tracker.track_to_slot[key]
        # Prefix match
        for stored, slot in self.tracker.track_to_slot.items():
            if stored.startswith(key) or key.startswith(stored):
                return slot
        return None

    # --- OneBox API ---

    async def navigate_to_performer(
        self,
        slot_ref: int,
        rovi_id: str,
        *,
        language: str = "en",
    ) -> bytes:
        """Navigate to a performer page: send NotifyLongNav + all OneBox calls.

        This mimics what the Mac client does when opening an artist page:
        1. Send NotifyLongNav for the performer
        2. Send 13 OneBox RPC calls for the page sections
        3. Return the nav_guid for tracking results

        Args:
            slot_ref: PerformerLite slot reference from proactive data.
            rovi_id: Rovi performer ID.
            language: Language code for localized content.

        Returns:
            The 16-byte nav_guid used for this navigation session.
        """
        nav_guid = os.urandom(16)

        # Step 1: NotifyLongNav
        nav_args = build_notify_long_nav_args("performer", rovi_id, nav_guid)
        await self.conn.send_data(SCHEMA_REF_NOTIFY_LONG_NAV, nav_args)
        log.info(">> NotifyLongNav for performer rovi:%s", rovi_id)

        # Step 2: Standard OneBox calls (2-arg)
        for schema_ref in _PERFORMER_ONEBOX_STANDARD:
            args = build_onebox_args(slot_ref, nav_guid)
            try:
                await self.conn.send_rpc_call(schema_ref, args, timeout=5.0)
            except asyncio.TimeoutError:
                log.debug("OneBox %d timeout (expected for some)", schema_ref)

        # Step 3: Localized OneBox calls (3-arg with language)
        for schema_ref in _PERFORMER_ONEBOX_LOCALIZED:
            args = build_onebox_localized_args(slot_ref, nav_guid, language)
            try:
                await self.conn.send_rpc_call(schema_ref, args, timeout=5.0)
            except asyncio.TimeoutError:
                log.debug("OneBox %d timeout", schema_ref)

        # Step 4: SimilarPerformers (3-arg with language list)
        args = build_onebox_similar_performers_args(
            slot_ref, nav_guid, [language]
        )
        try:
            await self.conn.send_rpc_call(ONEBOX_SIMILAR_PERFORMERS, args, timeout=5.0)
        except asyncio.TimeoutError:
            log.debug("OneBox SimilarPerformers timeout")

        return nav_guid

    async def send_onebox(
        self,
        schema_ref: int,
        slot_ref: int,
        nav_guid: bytes,
        *,
        timeout: float = 5.0,
    ) -> bytes | None:
        """Send a single OneBox RPC call.

        Returns the raw response bytes, or None on timeout.
        """
        args = build_onebox_args(slot_ref, nav_guid)
        try:
            return await self.conn.send_rpc_call(schema_ref, args, timeout=timeout)
        except asyncio.TimeoutError:
            return None

    # --- Internal ---

    async def _send_text_call(
        self, args: bytes, *, timeout: float = 15.0
    ) -> LocalizedDescriptionContainer:
        """Send a GetLocalizedEntityText call and parse the response."""
        self._all_data = bytearray()
        self._data_event = asyncio.Event()

        request_id = self.conn._next_request_id
        self.conn._next_request_id += 1

        method_marker = encode_le(7938)
        schema_bytes = encode_le(SCHEMA_REF_GET_LOCALIZED_ENTITY_TEXT)
        payload = method_marker + schema_bytes + args
        header = (
            bytes([0x43])
            + encode_be(request_id)
            + encode_be(len(payload))
        )
        msg = header + payload

        self._collecting_for = request_id
        self.conn._writer.write(msg)
        await self.conn._writer.drain()
        log.debug(">> text call req=%d (%d bytes)", request_id, len(msg))

        # Wait for data to arrive and settle (no new data for 2s = done)
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            self._data_event.clear()
            try:
                await asyncio.wait_for(self._data_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                if self._all_data:
                    break  # no new data for 2s and we have something

        data = bytes(self._all_data)
        self._collecting_for = None

        if not data:
            return LocalizedDescriptionContainer()

        return parse_localized_description_container(data)

    def _on_raw_data(self, data: bytes) -> None:
        """Collect all incoming data while waiting for a response."""
        if self._collecting_for is not None:
            self._all_data.extend(data)
            if hasattr(self, "_data_event"):
                self._data_event.set()
