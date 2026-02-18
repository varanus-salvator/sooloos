"""
Sooloos DistributedBroker TCP connection and handshake.

Self-contained implementation — no captured .bin files needed.
Builds ConnectRequest and method registrations from embedded protocol data.

Implements the connection lifecycle:
  1. TCP connect to the Core's binary protocol port
  2. ROON handshake (exchange broker IDs)
  3. ConnectRequest with protocol version and hash
  4. Method registration (72 methods)
  5. 9-channel keepalive loop
  6. RPC call/response exchange

Message types (first byte of each message):
  0x00  HEARTBEAT     Server heartbeat / null separator (1 byte, no payload)
  0x03  DATA          Proactive data / fire-and-forget RPCs
  0x04  SUB_CONFIRM   Subscription confirmations (length-prefixed, ~348 at connect)
  0x05  SHORT_ACK     Proactive object updates
  0x06  METHOD_REG    Register an RPC method
  0x07  TYPE_SCHEMA   Type definitions from server
  0x08  EVENT_NOTIFY  Server event notification (e.g. DeviceDb::ProductChanged)
  0x41  SUB_ACK       Subscription update ack (client→server)
  0x42  POST_CONNECT  Post-connect binary packet
  0x43  RPC_CALL      Invoke a registered RPC method
  0x46  RESP_ACK      Response acknowledgement (3 bytes: 46 <seq> 00)
  0x47  CONNECT_REQ   ConnectRequest (connection phase)
  0x80  SERVER_RESP   Server response / ConnectResponse
  0xC0  RPC_RESPONSE  RPC response (or keepalive when C0 xx 00)
"""

from __future__ import annotations

import asyncio
import logging
import os
import struct
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .varint import decode_be, decode_le, encode_be, encode_le

log = logging.getLogger(__name__)

# Separate logger for unknown/unrecognized protocol elements.
# Writes to sooloos/unknown_protocol.log for later analysis.
_unknown_log = logging.getLogger(__name__ + '.unknown')
_unknown_log.propagate = False
_unknown_handler = logging.FileHandler(
    Path(__file__).parent / 'unknown_protocol.log', mode='a',
)
_unknown_handler.setFormatter(
    logging.Formatter('%(asctime)s %(message)s')
)
_unknown_log.addHandler(_unknown_handler)
_unknown_log.setLevel(logging.DEBUG)


def uuid_to_guid_bytes(uuid_str: str) -> bytes:
    """Convert a UUID string to .NET GUID byte order (mixed-endian).

    .NET GUIDs use:
      - bytes 0-3: uint32 little-endian
      - bytes 4-5: uint16 little-endian
      - bytes 6-7: uint16 little-endian
      - bytes 8-15: big-endian (unchanged)
    """
    raw = bytes.fromhex(uuid_str.replace("-", ""))
    return bytes(
        [
            raw[3], raw[2], raw[1], raw[0],  # uint32 LE
            raw[5], raw[4],                    # uint16 LE
            raw[7], raw[6],                    # uint16 LE
            *raw[8:16],                        # BE unchanged
        ]
    )


# Message type constants
MSG_HEARTBEAT = 0x00
MSG_DATA = 0x03
MSG_SUB_CONFIRM = 0x04
MSG_SHORT_ACK = 0x05
MSG_METHOD_REG = 0x06
MSG_TYPE_SCHEMA = 0x07
MSG_EVENT_NOTIFY = 0x08
MSG_SUB_ACK = 0x41
MSG_POST_CONNECT = 0x42
MSG_RPC_CALL = 0x43
MSG_RESP_ACK = 0x46
MSG_CONNECT_REQ = 0x47
MSG_SERVER_RESP = 0x80
MSG_RPC_RESPONSE = 0xC0

# ConnectRequest message template (231 bytes).
# Contains: framing (47 01 81 63) + payload with ClientBrokerId GUID,
# ClientBrokerName="kirk", ProtocolVersion="28",
# ProtocolHash="aaedd22e...", ClientBranch="production".
# The placeholder GUID at offset 72 is replaced at runtime.
_CONNECT_REQ_TEMPLATE = bytes.fromhex(
    "47018163"
    "000000010001"
    "2c536f6f6c6f6f732e4d73672e44697374726962757465"
    "6442726f6b65722e436f6e6e65637452657175657374"
    "24840e436c69656e7442726f6b65724964"
    "aa054515f719b947bdcd0eabc941fbf6"
    "1e8110436c69656e7442726f6b65724e616d65"
    "00000004726f6f6e"
    "1b810f50726f746f636f6c56657273696f6e"
    "0000000232383e"
    "810c50726f746f636f6c48617368"
    "000000286161656464323265326536653435323233"
    "31653734646433303966666239643237613937353165"
    "6420810c436c69656e744272616e63680000000a"
    "70726f64756374696f6e05030503"
)
_CONNECT_REQ_GUID_PLACEHOLDER = bytes.fromhex("aa054515f719b947bdcd0eabc941fbf6")

# Post-connect packet (19 bytes, constant)
_POST_CONNECT = bytes.fromhex("420210bcd36e8478a3e111b2725b4a6188709b")

# 9-channel keepalive rotation (Mac client observed pattern)
_KEEPALIVE_IDS = [7, 4, 1, 2, 5, 3, 8, 9, 6]

# All 72 method registrations: (schema_ref, method_signature)
_METHOD_REGISTRATIONS = [
    (35, 'Sooloos.Broker.Api.Messaging::GetMessages(Base.ResultCallback)'),
    (1, 'Sooloos.Broker.Api.ClientData::Put(string, string)'),
    (8, 'Sooloos.Broker.Api.Broker::SetRemoteLocalTimeZone(string, double)'),
    (12931, 'Sooloos.Broker.Api.Library::DeserializeAlbumQuery(System.Byte[], Base.ResultCallback<Sooloos.Broker.Api.AlbumQueryCriteria>)'),
    (13061, 'Sooloos.Broker.Api.Library::GetExtendedTrackInfo(System.Collections.Generic.IEnumerable<Sooloos.Broker.Api.TrackBase>, Sooloos.Broker.Api.ExtendedTrackInfoIntent, Base.ResultCallback<System.Collections.Generic.IList<Sooloos.Broker.Api.ExtendedTrackInfo>>)'),
    (10372, 'Sooloos.Broker.Api.Library::GetLyrics(Sooloos.Broker.Api.TrackBase, Base.ResultCallback<Sooloos.Broker.Api.Lyrics>)'),
    (7429, 'Sooloos.Broker.Api.Library::GetAlbum(Sooloos.Broker.Api.AlbumBase, Base.ResultCallback<Sooloos.Broker.Api.Album>)'),
    (8197, 'Sooloos.Broker.Api.Library::GetPerformer(Sooloos.Broker.Api.PerformerBase, Sooloos.Broker.Api.GetPerformerMode, Base.ResultCallback<Sooloos.Broker.Api.Performer>)'),
    (8709, 'Sooloos.Broker.Api.Library::GetWork(Sooloos.Broker.Api.WorkBase, Sooloos.Broker.Api.GetWorkMode, Base.ResultCallback<Sooloos.Broker.Api.Work>)'),
    (13443, 'Sooloos.Broker.Api.Library::DeserializePerformerQuery(System.Byte[], Base.ResultCallback<Sooloos.Broker.Api.PerformerQueryCriteria>)'),
    (13699, 'Sooloos.Broker.Api.Library::DeserializeWorkQuery(System.Byte[], Base.ResultCallback<Sooloos.Broker.Api.WorkQueryCriteria>)'),
    (12163, 'Sooloos.Broker.Api.Library::DeserializeTagQuery(System.Byte[], Base.ResultCallback<Sooloos.Broker.Api.TagQueryCriteria>)'),
    (15236, 'Sooloos.Broker.Api.Library::GetPerformerLite(Sooloos.Broker.Api.PersistentPerformerId, Base.ResultCallback<Sooloos.Broker.Api.PerformerLite>)'),
    (7941, 'Sooloos.Broker.Api.Library::GetPerformer(Sooloos.Broker.Api.PerformerBase, Base.ResultCallback<Sooloos.Broker.Api.Performer>)'),
    (12803, 'Sooloos.Broker.Api.Library::SerializeAlbumQuery(Sooloos.Broker.Api.AlbumQueryCriteria, Base.ResultCallback<System.Byte[]>)'),
    (13315, 'Sooloos.Broker.Api.Library::SerializePerformerQuery(Sooloos.Broker.Api.PerformerQueryCriteria, Base.ResultCallback<System.Byte[]>)'),
    (1286, 'Sooloos.Broker.Api.Album::GetWorkCounts(Sooloos.Broker.Api.GetWorkCountsMode, bool, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.WorkCounts>>)'),
    (7173, 'Sooloos.Broker.Api.Library::GetLocalizedEntityText(System.Sooid?, long, string, System.Collections.Generic.IList<string>, Base.ResultCallback<Sooloos.Broker.Api.LocalizedDescriptionContainer>)'),
    (13571, 'Sooloos.Broker.Api.Library::SerializeWorkQuery(Sooloos.Broker.Api.WorkQueryCriteria, Base.ResultCallback<System.Byte[]>)'),
    (12035, 'Sooloos.Broker.Api.Library::SerializeTagQuery(Sooloos.Broker.Api.TagQueryCriteria, Base.ResultCallback<System.Byte[]>)'),
    (13828, 'Sooloos.Broker.Api.Library::GetPersistentPerformerId(Sooloos.Broker.Api.PerformerBase, Base.ResultCallback<Sooloos.Broker.Api.PersistentPerformerId>)'),
    (136, 'Sooloos.Broker.Api.Songkick::GetArtistEvents(long, Base.ResultCallback<Sooloos.Broker.Api.SongkickArtistEvents>)'),
    (1156, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerTopTracksV2(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.PerformerTopTracks>)'),
    (15875, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerRecommendedAlbums(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.PerformerRecommendedAlbums>)'),
    (260, 'Sooloos.Broker.Api.Library::GetOneBoxComposerWorksByForm(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.OneBox_WorksByForm>>)'),
    (900, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerNotableBandMembers(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerLite>>)'),
    (772, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerFeaturedCollaboration(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.OneBox_FeaturedCollaboration>)'),
    (15363, 'Sooloos.Broker.Api.Library::GetOneBoxSimilarComposers(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerWithExtras>>)'),
    (15235, 'Sooloos.Broker.Api.Library::GetOneBoxSimilarPerformers(Sooloos.Broker.Api.PerformerLite, System.Sooid, System.Collections.Generic.IList<string>, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerWithExtras>>)'),
    (15747, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerNewReleases(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.AlbumWithExtras>>)'),
    (5893, 'Sooloos.Broker.Api.Library::GetOneBoxHeydayAlbumsLocalized(Sooloos.Broker.Api.PerformerLite, System.Sooid, string, Base.ResultCallback<Sooloos.Broker.Api.OneBox_HeydayAlbums>)'),
    (644, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerFeaturedCoveredPerformer(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.OneBox_FeaturedCoveredPerformer>)'),
    (16131, 'Sooloos.Broker.Api.Library::GetOneBoxComposerTopConductors(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerWithExtras>>)'),
    (16003, 'Sooloos.Broker.Api.Library::GetOneBoxComposerTopPerformers(Sooloos.Broker.Api.PerformerLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerWithExtras>>)'),
    (516, 'Sooloos.Broker.Api.Library::GetOneBoxPerformerAlsoFromLocalized(Sooloos.Broker.Api.PerformerLite, System.Sooid, string, Base.ResultCallback<Sooloos.Broker.Api.OneBox_PerformerAlsoFrom>)'),
    (14595, 'Sooloos.Broker.Api.Library::BrowsePerformerWorks(Sooloos.Broker.Api.Profile, Sooloos.Broker.Api.PerformerLite, Sooloos.Broker.Api.WorkBrowserSpec, Base.ResultCallback<Sooloos.Broker.Api.PerformerWorksBrowser>)'),
    (14339, 'Sooloos.Broker.Api.Library::BrowsePerformerAlbums(Sooloos.Broker.Api.Profile, Sooloos.Broker.Api.PerformerLite, Sooloos.Broker.Api.AlbumBrowserSpec, Base.ResultCallback<Sooloos.Broker.Api.PerformerAlbumsBrowser>)'),
    (14851, 'Sooloos.Broker.Api.Library::BrowsePerformerTracks(Sooloos.Broker.Api.Profile, Sooloos.Broker.Api.PerformerLite, Sooloos.Broker.Api.TrackBrowserSpec, Base.ResultCallback<Sooloos.Broker.Api.PerformerTracksBrowser>)'),
    (9733, 'Sooloos.Broker.Api.Library::GetGenreLites(System.Collections.Generic.IEnumerable<string>, Base.ResultCallback<System.Collections.Generic.IList<Sooloos.Broker.Api.GenreLite>>)'),
    (16263, 'Sooloos.Broker.Api.Tidal::GetHistoryMixes(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (16135, 'Sooloos.Broker.Api.Tidal::GetDailyMixes(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (14983, 'Sooloos.Broker.Api.Tidal::GetFavoriteArtists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.PerformerLite>>)'),
    (14855, 'Sooloos.Broker.Api.Tidal::GetFavoriteAlbums(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.AlbumLite>>)'),
    (15111, 'Sooloos.Broker.Api.Tidal::GetFavoriteTracks(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.TrackLite>>)'),
    (13447, 'Sooloos.Broker.Api.Tidal::GetNewAlbums(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.AlbumLite>>)'),
    (13831, 'Sooloos.Broker.Api.Tidal::GetNewTracks(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.TrackLite>>)'),
    (12679, 'Sooloos.Broker.Api.Tidal::GetNewPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (13575, 'Sooloos.Broker.Api.Tidal::GetRecommendedAlbums(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.AlbumLite>>)'),
    (13959, 'Sooloos.Broker.Api.Tidal::GetRecommendedTracks(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.TrackLite>>)'),
    (12807, 'Sooloos.Broker.Api.Tidal::GetRecommendedPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (13191, 'Sooloos.Broker.Api.Tidal::GetPopularPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (13319, 'Sooloos.Broker.Api.Tidal::GetEssentialPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (13703, 'Sooloos.Broker.Api.Tidal::GetTopAlbums(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.AlbumLite>>)'),
    (14087, 'Sooloos.Broker.Api.Tidal::GetTopTracks(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.TrackLite>>)'),
    (14599, 'Sooloos.Broker.Api.Tidal::GetRisingAlbums(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.AlbumLite>>)'),
    (14727, 'Sooloos.Broker.Api.Tidal::GetRisingTracks(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.TrackLite>>)'),
    (15879, 'Sooloos.Broker.Api.Tidal::GetMoods(Base.ResultCallback<System.Collections.Generic.IList<Sooloos.Broker.Api.TidalMood>>)'),
    (14343, 'Sooloos.Broker.Api.Tidal::GetRecentlyUpdatedPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (14471, 'Sooloos.Broker.Api.Tidal::GetForgottenFavoritePlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (14215, 'Sooloos.Broker.Api.Tidal::GetHiResHeadphoneClassicsPlaylists(int, int, Base.ResultCallback<Sooloos.Broker.Api.PartialList<Sooloos.Broker.Api.Playlist>>)'),
    (15495, 'Sooloos.Broker.Api.Tidal::GetGenres(Base.ResultCallback<System.Collections.Generic.IList<Sooloos.Broker.Api.TidalGenre>>)'),
    (2310, 'Sooloos.Broker.Api.Performer::Destroy()'),
    (15112, 'Sooloos.Broker.Api.PerformerAlbumsBrowser::Discard()'),
    (14088, 'Sooloos.Broker.Api.PerformerTracksBrowser::Discard()'),
    (1796, 'Sooloos.Broker.Api.Library::GetOneBoxAlbumNewReleases(Sooloos.Broker.Api.AlbumLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.AlbumWithExtras>>)'),
    (1540, 'Sooloos.Broker.Api.Library::GetOneBoxAlbumMoreFromArtist(Sooloos.Broker.Api.AlbumLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.AlbumMoreFromArtist>)'),
    (1924, 'Sooloos.Broker.Api.Library::GetOneBoxAlbumMoreFromCollaborators(Sooloos.Broker.Api.AlbumLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.OneBox_MoreFromCollaborators>)'),
    (1284, 'Sooloos.Broker.Api.Library::GetOneBoxSimilarAlbums(Sooloos.Broker.Api.AlbumLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.OneBox_SimilarAlbums>)'),
    (15619, 'Sooloos.Broker.Api.Library::GetOneBoxAlbumSimilarPerformers(Sooloos.Broker.Api.AlbumLite, System.Sooid, System.Collections.Generic.IList<string>, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.PerformerWithExtras>>)'),
    (2052, 'Sooloos.Broker.Api.Library::GetOneBoxMoreFromGenre(Sooloos.Broker.Api.AlbumLite, System.Sooid, Base.ResultCallback<Sooloos.Broker.Api.DataList<Sooloos.Broker.Api.OneBox_MoreFromGenre>>)'),
    (1158, 'Sooloos.Broker.Api.Album::GetAlbums(System.Sooid, Sooloos.Broker.Api.MediaSource, Sooloos.Broker.Api.GetAlbumsMode, Sooloos.Broker.Api.PerformerAlbumQueryCriteria, Base.ResultCallback<Sooloos.Broker.Api.Query<Sooloos.Broker.Api.AlbumLite>>)'),
    (2181, 'Sooloos.Broker.Api.Library::NotifyLongNav(System.Sooid, string, System.Sooid)'),
]


def _build_method_reg(schema_ref: int, signature: str) -> bytes:
    """Build a single method registration message (0x06)."""
    sig_bytes = signature.encode('utf-8')
    schema_encoded = encode_le(schema_ref)
    sig_len_encoded = encode_be(len(sig_bytes))
    content = schema_encoded + sig_len_encoded + sig_bytes
    return bytes([MSG_METHOD_REG]) + encode_be(len(content)) + content


@dataclass
class PendingCall:
    """Tracks an in-flight RPC call waiting for a response."""

    request_id: int
    schema_ref: int
    future: asyncio.Future
    response_chunks: list[bytes] = field(default_factory=list)


class SooloosConnection:
    """Low-level TCP connection to a Roon Core's binary protocol.

    Self-contained: builds ConnectRequest and method registrations from
    embedded protocol data. No captured .bin files needed.

    Callbacks:
        on_proactive(msg_type: int, content: bytes) — called for each 0x05/0x03
            proactive message with the raw content (after length prefix).
        on_schema(content: bytes) — called for each 0x07 TYPE_SCHEMA message.
        _on_data(data: bytes) — raw TCP chunk callback (legacy, for broker).
    """

    def __init__(self, host: str, port: int, core_id: str):
        self.host = host
        self.port = port
        self.core_id = core_id
        self.server_broker_id = uuid_to_guid_bytes(core_id)
        self.client_broker_id = os.urandom(16)

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected = False
        self._schema_data: list[bytes] = []

        self._pending_calls: dict[int, PendingCall] = {}
        self._next_request_id = 10  # 1-9 reserved for keepalives
        self._read_task: asyncio.Task | None = None
        self._sub_ack_task: asyncio.Task | None = None
        self._keepalive_task: asyncio.Task | None = None
        self._on_data: Callable[[bytes], None] | None = None
        self._recv_buf = bytearray()

        # Proactive data callbacks
        self.on_proactive: Callable[[int, bytes], None] | None = None
        self.on_schema: Callable[[bytes], None] | None = None

        # Flow control: count proactive updates for SUB_ACK
        self._proactive_count = 0
        self._sub_ack_enabled = True

        # Stats
        self.stats: dict[str, int] = {
            'proactive_05': 0,
            'proactive_03': 0,
            'schemas': 0,
            'responses': 0,
            'keepalives': 0,
            'keepalives_sent': 0,
            'resp_acks': 0,
            'parse_errors': 0,
            'msg_0x00': 0,
            'msg_0x04': 0,
            'msg_0x08': 0,
        }

    async def connect(self) -> None:
        """Establish connection and complete the ROON handshake."""
        log.info("Connecting to %s:%d", self.host, self.port)
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port
        )

        # Step 1: ROON handshake
        handshake = b"ROON\x01\x04" + self.server_broker_id + self.client_broker_id
        self._writer.write(handshake)
        await self._writer.drain()
        log.debug(">> Handshake (%d bytes)", len(handshake))

        # Step 2: Read server response (ACK + ServerBrokerId)
        response = await self._reader.read(28)
        if len(response) < 6 or response[:4] != b"ROON":
            raise ConnectionError(f"Invalid handshake response: {response[:20].hex()}")

        # Parse ROON frames
        off = 0
        while off + 6 <= len(response) and response[off : off + 4] == b"ROON":
            frame_type = response[off + 5]
            if frame_type == 0x80:
                # ACK — send ready signal
                self._writer.write(b"ROON\x01\x02")
                await self._writer.drain()
                log.debug("<< ACK, >> Ready signal")
                off += 6
            elif frame_type == 0x82:
                server_id = response[off + 6 : off + 22]
                log.debug("<< Server BrokerId: %s", server_id.hex())
                off += 22
            else:
                off += 6

        # Step 3: ConnectRequest
        await self._send_connect_request()

        # Step 4: Post-connect packet
        self._writer.write(_POST_CONNECT)
        await self._writer.drain()
        log.debug(">> Post-connect packet")

        # Step 5: Read ConnectResponse + initial TYPE_SCHEMA dump
        await self._drain_setup_data()

        # Step 6: Register methods
        await self._register_methods()

        self._connected = True
        log.info("Connected and registered %d methods, %d schemas",
                 len(_METHOD_REGISTRATIONS), len(self._schema_data))

        # Start background reader
        self._read_task = asyncio.create_task(self._read_loop())

        # Start SUB_ACK flow control
        if self._sub_ack_enabled:
            self._sub_ack_task = asyncio.create_task(self._sub_ack_loop())

        # Start 9-channel keepalive loop
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())

    async def _send_connect_request(self) -> None:
        """Send ConnectRequest, patching the ClientBrokerId into the template."""
        req = bytearray(_CONNECT_REQ_TEMPLATE)
        idx = req.find(_CONNECT_REQ_GUID_PLACEHOLDER)
        if idx >= 0:
            req[idx : idx + 16] = self.client_broker_id
        self._writer.write(bytes(req))
        await self._writer.drain()
        log.debug(">> ConnectRequest (%d bytes)", len(req))

    async def _drain_setup_data(self, timeout: float = 5.0) -> None:
        """Read and parse ConnectResponse + TYPE_SCHEMA dump during connection setup.

        The server sends a ConnectResponse, a large type schema dump (~100KB),
        and an initial SHORT_ACK with ~120KB of proactive data.

        We parse INCREMENTALLY as data arrives (not batch-at-end), so large
        messages don't block subsequent smaller ones. We also send SUB_ACK
        during the drain to keep the server's flow control happy.
        """
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        total_received = 0
        last_ack_time = loop.time()

        while loop.time() < deadline:
            try:
                remaining_time = deadline - loop.time()
                chunk = await asyncio.wait_for(
                    self._reader.read(65536),
                    timeout=min(0.5, max(0.1, remaining_time)),
                )
                if not chunk:
                    break
                self._recv_buf.extend(chunk)
                total_received += len(chunk)

                # Parse incrementally after each chunk
                self._parse_messages()

                # Send SUB_ACK periodically to keep data flowing
                now = loop.time()
                if self._proactive_count > 0 and now - last_ack_time >= 0.5:
                    count = self._proactive_count
                    self._proactive_count = 0
                    ack = bytes([MSG_SUB_ACK, min(count, 255), 0x00])
                    self._writer.write(ack)
                    await self._writer.drain()
                    last_ack_time = now
                    log.debug(">> Setup SUB_ACK count=%d", count)

            except asyncio.TimeoutError:
                # No data for 0.5s — if we've parsed schemas, we're done
                if self.stats['schemas'] > 0:
                    break

        # Final parse pass
        self._parse_messages()

        # If the buffer starts with an incomplete large message (the initial
        # ~120KB SHORT_ACK), try to parse its partial content as proactive
        # data. The server often doesn't send the remaining few KB, so
        # waiting for it in the read_loop would block ALL subsequent parsing.
        #
        # The partial content may contain multiple concatenated proactive
        # objects (the server's initial library data dump). We parse as many
        # complete objects as possible and discard the truncated tail.
        if len(self._recv_buf) > 5:
            try:
                b0 = self._recv_buf[0]
                if b0 in (MSG_SHORT_ACK, MSG_DATA):
                    content_len, c = decode_be(self._recv_buf, 1)
                    header_len = 1 + c
                    total_needed = header_len + content_len
                    have = len(self._recv_buf) - header_len
                    if total_needed > len(self._recv_buf) and content_len > 1024:
                        log.info(
                            "Setup: parsing partial 0x%02x content "
                            "(%d/%d bytes, %.0f%%)",
                            b0, have, content_len,
                            100 * have / content_len if content_len else 0)
                        partial = bytes(self._recv_buf[header_len:])
                        parsed = self._parse_partial_proactive(partial)
                        log.info("Setup: extracted %d objects from partial "
                                 "message", parsed)
                        self._recv_buf.clear()
            except (ValueError, IndexError):
                pass

        # Send final SUB_ACK for anything parsed
        if self._proactive_count > 0:
            count = self._proactive_count
            self._proactive_count = 0
            ack = bytes([MSG_SUB_ACK, min(count, 255), 0x00])
            self._writer.write(ack)
            await self._writer.drain()
            log.debug(">> Setup final SUB_ACK count=%d", count)

        remaining = len(self._recv_buf)
        log.info("Setup: %d bytes received, %d remaining, %d schemas, "
                 "%d proactive_05, %d proactive_03, %d parse errors",
                 total_received, remaining, self.stats['schemas'],
                 self.stats['proactive_05'], self.stats['proactive_03'],
                 self.stats['parse_errors'])

    async def _register_methods(self) -> None:
        """Build and send all 72 method registrations."""
        for i, (schema_ref, signature) in enumerate(_METHOD_REGISTRATIONS):
            reg = _build_method_reg(schema_ref, signature)
            self._writer.write(reg)
            if i % 10 == 9:
                await self._writer.drain()
                await asyncio.sleep(0.01)
        await self._writer.drain()
        log.debug(">> Sent %d method registrations", len(_METHOD_REGISTRATIONS))

    async def _read_loop(self) -> None:
        """Background task reading from the TCP stream."""
        try:
            while True:
                data = await self._reader.read(65536)
                if not data:
                    log.info("Connection closed by server")
                    break
                self._handle_incoming(data)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.error("Read loop error: %s", e)

    def _handle_incoming(self, data: bytes) -> None:
        """Process incoming TCP data through sequential message parser."""
        if self._on_data:
            self._on_data(data)

        self._recv_buf.extend(data)
        self._parse_messages()

    def _parse_messages(self) -> None:
        """Parse complete messages sequentially from the receive buffer.

        Handles all known server->client message types with proper framing.
        """
        buf = self._recv_buf
        while len(buf) > 0:
            consumed = self._try_parse_one(buf)
            if consumed == 0:
                break  # incomplete message, wait for more data
            if consumed < 0:
                # Unknown byte — log to both main log and unknown_protocol.log
                preview = buf[:min(64, len(buf))].hex()
                log.warning("Unknown byte 0x%02x, context: %s", buf[0], preview)
                _unknown_log.warning(
                    "UNKNOWN_BYTE 0x%02x  context=%s  total_errors=%d",
                    buf[0], preview, self.stats['parse_errors'] + 1,
                )
                buf = buf[1:]
                self.stats['parse_errors'] += 1
                continue
            buf = buf[consumed:]

        self._recv_buf = bytearray(buf)

    def _try_parse_one(self, buf: bytearray) -> int:
        """Try to parse one message from the buffer.

        Returns:
            >0: bytes consumed (message parsed successfully)
             0: incomplete message (need more data)
            -1: unrecognized byte (skip it)
        """
        if not buf:
            return 0

        b0 = buf[0]

        try:
            # 0x05 SHORT_ACK — proactive object updates (variable length!)
            if b0 == MSG_SHORT_ACK:
                return self._parse_length_prefixed(buf, b0)

            # 0x03 DATA — proactive data OR fire-and-forget RPCs
            if b0 == MSG_DATA:
                return self._parse_length_prefixed(buf, b0)

            # 0xC0 RPC_RESPONSE
            if b0 == MSG_RPC_RESPONSE:
                return self._parse_rpc_response(buf)

            # 0x07 TYPE_SCHEMA
            if b0 == MSG_TYPE_SCHEMA:
                return self._parse_schema(buf)

            # 0x46 RESP_ACK — always 3 bytes: 46 <seq> 00
            if b0 == 0x46:
                if len(buf) < 3:
                    return 0
                self.stats['resp_acks'] += 1
                return 3

            # 0x80 CONNECT_RESP / SERVER_RESP
            if b0 == MSG_SERVER_RESP:
                return self._parse_header_payload(buf)

            # 0x06 METHOD_REG (server shouldn't send, but handle gracefully)
            if b0 == MSG_METHOD_REG:
                return self._parse_length_prefixed(buf, b0)

            # 0x43 RPC_CALL (server->client, rare)
            if b0 == MSG_RPC_CALL:
                return self._parse_header_payload(buf)

            # 0x42 POST_CONNECT (server shouldn't send, but handle)
            if b0 == MSG_POST_CONNECT:
                return self._parse_length_prefixed(buf, b0)

            # 0x08 — server event notification (e.g. DeviceDb::ProductChanged)
            if b0 == 0x08:
                self.stats['msg_0x08'] += 1
                consumed = self._parse_length_prefixed(buf, b0)
                if consumed > 0 and self.stats['msg_0x08'] <= 50:
                    # Extract method name from content
                    content = buf[1:consumed]
                    method = ''
                    if len(content) >= 3:
                        # content: <BE:content_len> <marker?> <BE:str_len> <string> <payload>
                        try:
                            clen, c1 = decode_be(content, 0)
                            if c1 + 2 <= len(content):
                                slen = content[c1 + 1]  # string length
                                start = c1 + 2
                                method = content[start:start + slen].decode('utf-8', errors='replace')
                        except Exception:
                            pass
                    payload_hex = content[:min(len(content), 64)].hex()
                    _unknown_log.debug(
                        "MSG_0x08 #%d  method=%r  raw=%s",
                        self.stats['msg_0x08'], method, payload_hex,
                    )
                return consumed

            # 0x00 — server heartbeat / null separator (single byte, no payload)
            if b0 == 0x00:
                self.stats['msg_0x00'] += 1
                # Log context: what follows the 0x00?
                if self.stats['msg_0x00'] <= 50:
                    after = buf[1:min(17, len(buf))].hex() if len(buf) > 1 else '-'
                    _unknown_log.debug(
                        "MSG_0x00 #%d  next_bytes=%s",
                        self.stats['msg_0x00'], after,
                    )
                return 1

            # 0x04 — unknown purpose, length-prefixed
            if b0 == 0x04:
                self.stats['msg_0x04'] += 1
                consumed = self._parse_length_prefixed(buf, b0)
                if consumed > 0 and self.stats['msg_0x04'] <= 50:
                    payload = buf[1:min(consumed, 65)].hex()
                    _unknown_log.debug(
                        "MSG_0x04 #%d  len=%d  payload=%s",
                        self.stats['msg_0x04'], consumed - 1, payload,
                    )
                return consumed

        except (ValueError, IndexError):
            return 0  # likely truncated varint, need more data

        # ROON frame (leftover from handshake): 52 4f 4f 4e 01 xx [payload]
        if b0 == 0x52 and len(buf) >= 6 and buf[:4] == b'ROON':
            frame_type = buf[5]
            if frame_type == 0x82 and len(buf) >= 22:
                return 22  # ROON\x01\x82 + 16-byte server broker ID
            return 6  # minimal ROON frame

        return -1  # unknown byte, skip

    def _parse_length_prefixed(self, buf: bytearray, msg_type: int) -> int:
        """Parse a message with format: <type> <BE:content_len> <content>."""
        pos = 1
        content_len, c = decode_be(buf, pos)
        pos += c
        if pos + content_len > len(buf):
            return 0  # incomplete

        content = bytes(buf[pos:pos + content_len])

        if msg_type in (MSG_SHORT_ACK, MSG_DATA):
            self._proactive_count += 1
            if msg_type == MSG_SHORT_ACK:
                self.stats['proactive_05'] += 1
            else:
                self.stats['proactive_03'] += 1
            if self.on_proactive and content_len > 5:
                try:
                    self.on_proactive(msg_type, content)
                except Exception as e:
                    log.debug("Proactive callback error: %s", e)

        return pos + content_len

    def _parse_schema(self, buf: bytearray) -> int:
        """Parse TYPE_SCHEMA: 07 <BE:content_len> <content>."""
        pos = 1
        content_len, c = decode_be(buf, pos)
        pos += c
        if pos + content_len > len(buf):
            return 0

        content = bytes(buf[pos:pos + content_len])
        self._schema_data.append(content)
        self.stats['schemas'] += 1

        if self.on_schema:
            try:
                self.on_schema(content)
            except Exception as e:
                log.debug("Schema callback error: %s", e)

        return pos + content_len

    def _parse_rpc_response(self, buf: bytearray) -> int:
        """Parse RPC_RESPONSE: c0 <BE:request_id> <BE:payload_len> <payload>."""
        pos = 1
        request_id, c = decode_be(buf, pos)
        pos += c
        payload_len, c = decode_be(buf, pos)
        pos += c

        if payload_len == 0:
            self.stats['keepalives'] += 1
            return pos  # keepalive

        if pos + payload_len > len(buf):
            return 0  # incomplete

        payload = bytes(buf[pos:pos + payload_len])

        if request_id in self._pending_calls:
            call = self._pending_calls.pop(request_id)
            if not call.future.done():
                call.future.set_result(payload)
            log.debug("<< Response for req %d (%d bytes)", request_id, len(payload))
            self.stats['responses'] += 1

        return pos + payload_len

    def _parse_header_payload(self, buf: bytearray) -> int:
        """Parse message with: <type> <BE:id> <BE:payload_len> <payload>."""
        pos = 1
        _, c = decode_be(buf, pos)
        pos += c
        payload_len, c = decode_be(buf, pos)
        pos += c
        if pos + payload_len > len(buf):
            return 0
        return pos + payload_len

    def _parse_partial_proactive(self, data: bytes) -> int:
        """Parse proactive data from an incomplete large message.

        The initial ~120KB SHORT_ACK from the server may contain:
        (a) A single large proactive object
        (b) Multiple concatenated proactive objects (library data dump)
        (c) Inner-framed SHORT_ACK messages (05 <len> <content>)*

        Tries multiple strategies and passes found objects to on_proactive.
        Returns number of objects extracted.
        """
        from .proactive_decoder import decode_proactive_content, _load_schemas
        _load_schemas()

        log.info("Partial content: %d bytes, header: %s",
                 len(data), data[:32].hex(' ') if len(data) >= 32 else data.hex(' '))

        parsed = 0

        # Strategy 1: inner-framed SHORT_ACK messages (05 <len> <content>)*
        if len(data) > 3 and data[0] == MSG_SHORT_ACK:
            pos = 0
            while pos < len(data) - 3:
                if data[pos] != MSG_SHORT_ACK:
                    break
                try:
                    inner_len, c = decode_be(data, pos + 1)
                    inner_start = pos + 1 + c
                    if inner_start + inner_len > len(data):
                        break  # truncated last message
                    content = bytes(data[inner_start:inner_start + inner_len])
                    self._proactive_count += 1
                    self.stats['proactive_05'] += 1
                    if self.on_proactive and inner_len > 5:
                        try:
                            self.on_proactive(MSG_SHORT_ACK, content)
                        except Exception:
                            pass
                    parsed += 1
                    pos = inner_start + inner_len
                except (ValueError, IndexError):
                    break
            if parsed > 0:
                log.info("Strategy inner-framed: extracted %d objects", parsed)
                return parsed

        # Strategy 2: concatenated raw objects (slot_ref + type_id + fields)*
        # Each object's fields end with a 0x00 end marker, letting us
        # find object boundaries.
        pos = 0
        while pos < len(data) - 5:
            obj_start = pos
            try:
                slot_ref, c = decode_be(data, pos)
                pos += c
                type_id, c = decode_le(data, pos)
                pos += c

                # Scan for the 0x00 end marker by parsing fields
                # We limit field parsing to a reasonable boundary
                end = min(len(data), pos + 4096)
                field_count = 0
                while pos < end:
                    tag = data[pos]
                    if tag == 0x00:
                        pos += 1  # consume end marker
                        break
                    pos += 1
                    field_count += 1
                    # Skip field value by trying to find the next tag
                    # This is a rough scan — we just need to find 0x00
                    # The actual parsing happens in on_proactive
                else:
                    break  # no end marker found within 4KB

                if field_count == 0:
                    break  # empty object, likely mis-parse

                # Re-parse this object properly
                obj_data = bytes(data[obj_start:pos])
                self._proactive_count += 1
                self.stats['proactive_05'] += 1
                if self.on_proactive and len(obj_data) > 5:
                    try:
                        self.on_proactive(MSG_SHORT_ACK, obj_data)
                    except Exception:
                        pass
                parsed += 1
            except (ValueError, IndexError):
                break

        if parsed > 1:
            log.info("Strategy concatenated: extracted %d objects", parsed)
            return parsed

        # Strategy 3: single large object (pass all data to decoder)
        parsed = 0
        try:
            obj = decode_proactive_content(data)
            log.info("Single object: slot=%d type_id=%s type=%s fields=%d",
                     obj.slot_ref, obj.type_id, obj.type_name, len(obj.fields))
            for f in obj.fields[:20]:
                log.info("  %s = %s", f.field_name, repr(f.value)[:100])
            self._proactive_count += 1
            self.stats['proactive_05'] += 1
            if self.on_proactive:
                try:
                    self.on_proactive(MSG_SHORT_ACK, data)
                except Exception:
                    pass
            parsed = 1
        except Exception as e:
            log.info("Single-object parse failed: %s", e)

        # Log rovi: pattern count for diagnostics
        rovi_count = data.count(b'\xbf\x00')
        if rovi_count:
            log.info("Found %d rovi: sooid markers in partial content", rovi_count)

        return parsed

    async def _sub_ack_loop(self) -> None:
        """Send SUB_ACK every ~1 second to acknowledge proactive updates."""
        try:
            while True:
                await asyncio.sleep(1.0)
                count = self._proactive_count
                if count > 0:
                    self._proactive_count = 0
                    ack = bytes([MSG_SUB_ACK, min(count, 255), 0x00])
                    self._writer.write(ack)
                    await self._writer.drain()
                    log.debug(">> SUB_ACK count=%d", count)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.error("SUB_ACK loop error: %s", e)

    async def _keepalive_loop(self) -> None:
        """Send keepalives on 9 channels in Mac client rotation order.

        The Mac client sends C0 <req_id> 00 on req_ids 1-9 in the order
        7,4,1,2,5,3,8,9,6 — one per second. This keeps all 9 subscription
        channels alive and triggers more proactive data delivery.
        """
        try:
            idx = 0
            while True:
                await asyncio.sleep(1.0)
                ka_id = _KEEPALIVE_IDS[idx % len(_KEEPALIVE_IDS)]
                self._writer.write(bytes([MSG_RPC_RESPONSE, ka_id, 0x00]))
                await self._writer.drain()
                self.stats['keepalives_sent'] += 1
                idx += 1
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.error("Keepalive loop error: %s", e)

    async def send_rpc_call(
        self, schema_ref: int, args: bytes, *, timeout: float = 10.0
    ) -> bytes:
        """Send an RPC call and wait for the response.

        Args:
            schema_ref: The schema type reference for the method.
            args: Serialized argument bytes.
            timeout: Response timeout in seconds.

        Returns:
            Raw response payload bytes.
        """
        request_id = self._next_request_id
        self._next_request_id += 1

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        self._pending_calls[request_id] = PendingCall(
            request_id=request_id,
            schema_ref=schema_ref,
            future=future,
        )

        # Build RPC call: 43 <BE:request_id> <BE:payload_len> <LE:method_marker> <LE:schema_ref> <args>
        method_marker = encode_le(7938)  # 82 3e
        schema_bytes = encode_le(schema_ref)
        payload = method_marker + schema_bytes + args
        header = bytes([MSG_RPC_CALL]) + encode_be(request_id) + encode_be(len(payload))
        msg = header + payload

        self._writer.write(msg)
        await self._writer.drain()
        log.debug(">> RPC call req=%d schema_ref=%d (%d bytes)", request_id, schema_ref, len(msg))

        return await asyncio.wait_for(future, timeout)

    async def send_data(self, schema_ref: int, args: bytes) -> None:
        """Send a fire-and-forget DATA message (0x03).

        Used for notifications like NotifyLongNav that don't expect a response.
        """
        method_marker = encode_le(7938)
        schema_bytes = encode_le(schema_ref)
        payload = method_marker + schema_bytes + args
        msg = bytes([MSG_DATA]) + encode_be(len(payload)) + payload

        self._writer.write(msg)
        await self._writer.drain()
        log.debug(">> DATA schema_ref=%d (%d bytes)", schema_ref, len(msg))

    async def send_raw(self, data: bytes) -> None:
        """Send raw bytes on the connection."""
        self._writer.write(data)
        await self._writer.drain()

    async def close(self) -> None:
        """Close the connection."""
        for task in (self._keepalive_task, self._sub_ack_task, self._read_task):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        self._connected = False
        log.info("Connection closed (stats: %s)", self.stats)

    @classmethod
    def from_captured_data(
        cls,
        host: str,
        port: int,
        core_id: str,
        data_dir: str | Path | None = None,
    ) -> SooloosConnection:
        """Create a connection (legacy compatibility).

        The data_dir parameter is no longer needed — all protocol data is
        now embedded in the code. This method exists for backward compatibility.
        """
        return cls(host=host, port=port, core_id=core_id)
