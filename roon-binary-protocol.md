# Roon Binary Protocol Specification

Roon's native clients communicate with the Core via a proprietary binary protocol
over TCP, separate from the public Moo/WebSocket extension API. This protocol
provides access to artist biographies, album reviews, lyrics, and rich metadata.

The protocol is built on .NET/Mono serialization conventions (Roon originated as
"Sooloos"). It uses a custom varint encoding with two different byte orderings
depending on context.

Reference implementation: [`sooloos/`](../sooloos/) (Python, asyncio, zero dependencies)
Research log: [`roon-protocol-research-log.md`](roon-protocol-research-log.md)

---

## 1. Discovery

### SOOD Multicast

Roon Cores are discovered via the SOOD UDP multicast protocol.

- Multicast group: `239.255.90.90`, port `9003`
- Query packet: `SOOD\x02` + service_id `00720724-5143-4a9b-abac-0e50cba674bb`
- Response fields: `name`, `unique_id`, `http_port`, `https_port`, `tcp_port`

### Binary Port Discovery

The binary protocol port is **not** advertised via SOOD. Discover it by probing
candidate ports with a 38-byte probe:

```
ROON\x01\x04 + 32 zero bytes
```

The binary port responds with `ROON\x01\x80`. Probe strategy: `http_port+2`,
`+1`, `+3`, `+4`.

---

## 2. Varint Encoding

The protocol uses **two distinct varint encodings**. Both use 7 data bits per byte
with MSB as continuation flag, but differ in byte significance order.

### Big-Endian varint (BE)

Used for: **all lengths and sizes** — message framing, string lengths, object sizes,
slot references.

Most-significant 7-bit group in the first byte.

```
134 → 81 06     ((1<<7) | 6)
275 → 82 13     ((2<<7) | 0x13)
38039 → 82 a9 17
```

### Little-Endian varint (LE)

Used for: **protocol identifiers** — method_marker, schema_type_ref, type_id
in proactive data.

Least-significant 7-bit group in the first byte. Same as Protocol Buffers.

```
7938  → 82 3e    (0x02 | 0x3e<<7)
15236 → 84 77    (0x04 | 0x77<<7)
10499 → 83 52    (0x03 | 0x52<<7)
```

### Summary

| Context | Encoding |
|---------|----------|
| Message payload_len | BE |
| String lengths | BE |
| Object sizes | BE |
| Slot references (in proactive data) | BE |
| Request IDs (in framing) | BE |
| Method marker (constant 7938) | LE |
| Schema type ref (in RPC calls / method reg) | LE |
| Type ID (in proactive data headers) | LE |

For values 0–127, both encodings produce identical bytes.

---

## 3. Connection Lifecycle

### Step 1: TCP Handshake

Client sends 38 bytes:
```
ROON\x01\x04 <server_broker_id:16> <client_broker_id:16>
```

- `server_broker_id`: Core's UUID in .NET GUID byte order (mixed-endian)
- `client_broker_id`: Random 16 bytes

**.NET GUID byte order** for UUID `AABBCCDD-EEFF-1122-3344-556677889900`:
```
DD CC BB AA   (uint32 LE)
FF EE         (uint16 LE)
22 11         (uint16 LE)
33 44 55 66 77 88 99 00   (bytes 8-15, unchanged)
```

### Step 2: Server Response

Server sends 28 bytes (may arrive as one TCP segment):
```
ROON\x01\x80                          (ACK, 6 bytes)
ROON\x01\x82 <server_broker_id:16>    (Server ID, 22 bytes)
```

### Step 3: Client Ready

```
ROON\x01\x02   (6 bytes)
```

### Step 4: ConnectRequest (0x47)

```
47 <BE:request_id=1> <BE:payload_len> <payload>
```

Payload is a serialized `Sooloos.Msg.DistributedBroker.ConnectRequest`:

| Field | Value |
|-------|-------|
| ClientBrokerId | 16-byte random GUID |
| ClientBrokerName | "kirk" |
| ProtocolVersion | "28" |
| ProtocolHash | "aaedd22e2e6e452231e74dd309ffb9d27a9751ed" |
| ClientBranch | "production" |

Payload terminates with `05 03 05 03`.

### Step 5: Server Setup

1. **ConnectResponse** (0x80) — BrokerId, BrokerName
2. **Type schema dump** (0x07 messages, ~100KB, ~139 schemas)

### Step 6: Client Setup

1. **Post-connect packet** (0x42, 19 bytes):
   `42 02 10 bc d3 6e 84 78 a3 e1 11 b2 72 5b 4a 61 88 70 9b`
2. **72 method registrations** (0x06 messages)

### Step 7: Initial Data Exchange

1. Server sends initial DATA burst (0x03, ~710 proactive objects)
2. Server sends SUB_CONFIRM burst (0x04, ~343 subscription confirmations)

### Step 8: Steady State

- Server → Client: HEARTBEAT (0x00, ~1/sec), proactive updates (0x03/0x05), events (0x08)
- Client → Server: SUB_ACK (0x41, ~1/sec), keepalives (0xC0 on request_ids 1–9)

---

## 4. Message Framing

### General Format

```
<type:1 byte> [<BE:request_id>] [<BE:payload_len>] [<payload>]
```

All length/size fields use BE varints. Protocol identifiers within payloads
(method_marker, schema_type_ref) use LE varints.

### Large Messages

Large responses (e.g., 13KB biography) are sent as one message with the full
`payload_len` in the header. The payload spans multiple TCP segments. There is
no message-level splitting — each message contains the complete payload.

---

## 5. Message Types

| Byte | Name | Direction | Format |
|------|------|-----------|--------|
| `0x00` | HEARTBEAT | S→C | Single bare byte, no payload |
| `0x03` | DATA | Both | `03 <BE:content_len> <content>` |
| `0x04` | SUB_CONFIRM | S→C | `04 <BE:content_len> <content>` |
| `0x05` | SHORT_ACK | S→C | `05 <BE:content_len> <content>` |
| `0x06` | METHOD_REG | C→S | `06 <BE:content_len> <content>` |
| `0x07` | TYPE_SCHEMA | S→C | `07 <BE:content_len> <content>` |
| `0x08` | EVENT_NOTIFY | S→C | `08 <BE:content_len> <content>` |
| `0x41` | SUB_ACK | C→S | `41 <count> 00` (3 bytes fixed) |
| `0x42` | POST_CONNECT | C→S | `42 02 <17 bytes>` (19 bytes fixed) |
| `0x43` | RPC_CALL | C→S | `43 <BE:request_id> <BE:payload_len> <payload>` |
| `0x46` | RESP_ACK | S→C | `46 <seq> 00` (3 bytes fixed) |
| `0x47` | CONNECT_REQ | C→S | `47 <BE:request_id> <BE:payload_len> <payload>` |
| `0x80` | CONNECT_RESP | S→C | Connection phase only |
| `0xC0` | RPC_RESPONSE | S→C | `C0 <BE:request_id> <BE:payload_len> <payload>` |

### HEARTBEAT (0x00)

Single `0x00` byte, ~1/sec. No payload. TCP-level keepalive.

### DATA (0x03) — Bidirectional

**Client → Server**: Two sub-types:

1. **Fire-and-forget RPC** (40+ bytes):
   ```
   03 <BE:content_len> <LE:method_marker=7938> <LE:schema_ref> <args>
   ```
   Same structure as RPC_CALL but without request_id framing. No response expected.

2. **Short inline data** (5–7 bytes):
   ```
   03 05 <5 bytes>
   ```
   Object reference management (subscribe/unsubscribe for proactive updates).

**Server → Client**: Proactive object updates (the bulk of traffic, 20K+ msgs/session):
```
03 <BE:content_len> <BE:slot_ref> <LE:type_id> <tagged_fields>
```

### SUB_CONFIRM (0x04)

~343 messages sent in bulk after connection setup. Confirms subscription channels.

### SHORT_ACK (0x05)

Proactive object updates, same content format as server→client DATA:
```
05 <BE:content_len> <BE:slot_ref> <LE:type_id> <tagged_fields>
```

### METHOD_REG (0x06)

```
06 <BE:content_len> <LE:schema_type_ref> <BE:string_len> <method_signature_utf8>
```

### TYPE_SCHEMA (0x07)

Type definitions sent during connection setup. See §8.

### EVENT_NOTIFY (0x08)

Server event notification containing a method name string:
```
08 <BE:content_len> <BE:prefix_len> <prefix_byte> <string_len> <method_name_utf8>
```

Known events: `Sooloos.Broker.Api.DeviceDb::ProductChanged`

### SUB_ACK (0x41)

Client flow-control acknowledgment, sent ~1/sec:
```
41 <update_count> 00
```
The `update_count` (2–26) indicates how many proactive updates were processed.

### RESP_ACK (0x46)

Server sends after each RPC_RESPONSE:
```
46 <seq> 00
```
`seq` is a slot number (1–6), not the request_id.

### RPC_RESPONSE (0xC0)

```
C0 <BE:request_id> <BE:payload_len> <payload>
```

Payload starts with a status string (e.g., `07 "Success"`), followed by result data.
Also used for keepalives: `C0 <id> 00` (empty response on a subscription channel).

---

## 6. Keepalive System

The client maintains 9 subscription channels (request_ids 1–9) and sends keepalives
on each, rotating through them ~3/sec on a ~10-second cycle per channel.

**Rotation order**: `7, 4, 1, 2, 5, 3, 8, 9, 6` — repeating.

Each keepalive is: `C0 <request_id> 00`.

These channels correspond to system-level subscriptions (zones, transport, signal path,
outputs, queue, locations, settings, etc.). Without keepalives on all 9 channels, the
server withholds some proactive data streams.

---

## 7. RPC System

### RPC Call (0x43)

```
43 <BE:request_id> <BE:payload_len> <LE:method_marker=7938> <LE:schema_type_ref> <args>
```

- `method_marker` is always LE varint 7938 (`82 3e`)
- `schema_type_ref` identifies the method (from METHOD_REG)
- `args` are serialized using the format described in §9

### RPC Response (0xC0)

```
C0 <BE:request_id> <BE:payload_len> <status_string> <result_data>
```

Followed by `46 <seq> 00` (RESP_ACK).

### Fire-and-Forget (0x03)

Same internal structure as RPC_CALL but sent as DATA without request_id framing.
No response. Used for NotifyLongNav and other notifications.

### Method Catalog (72 methods)

#### Library — Core Metadata

| schema_ref | Method |
|-----------|--------|
| 7429 | `Library::GetAlbum(AlbumBase, ResultCallback<Album>)` |
| 7941 | `Library::GetPerformer(PerformerBase, ResultCallback<Performer>)` |
| 8197 | `Library::GetPerformer(PerformerBase, GetPerformerMode, ResultCallback<Performer>)` |
| 8709 | `Library::GetWork(WorkBase, GetWorkMode, ResultCallback<Work>)` |
| 15236 | `Library::GetPerformerLite(PersistentPerformerId, ResultCallback<PerformerLite>)` |
| **7173** | **`Library::GetLocalizedEntityText(Sooid?, long, string, IList<string>, ResultCallback<LocalizedDescriptionContainer>)`** |
| 13061 | `Library::GetExtendedTrackInfo(IEnumerable<TrackBase>, ExtendedTrackInfoIntent, ResultCallback<IList<ExtendedTrackInfo>>)` |
| 10372 | `Library::GetLyrics(TrackBase, ResultCallback<Lyrics>)` |
| 13828 | `Library::GetPersistentPerformerId(PerformerBase, ResultCallback<PersistentPerformerId>)` |
| 9733 | `Library::GetGenreLites(IEnumerable<string>, ResultCallback<IList<GenreLite>>)` |

#### Library — Serialize/Deserialize Queries

| schema_ref | Method |
|-----------|--------|
| 12803 | `Library::SerializeAlbumQuery(AlbumQueryCriteria, ResultCallback<Byte[]>)` |
| 12931 | `Library::DeserializeAlbumQuery(Byte[], ResultCallback<AlbumQueryCriteria>)` |
| 13315 | `Library::SerializePerformerQuery(PerformerQueryCriteria, ResultCallback<Byte[]>)` |
| 13443 | `Library::DeserializePerformerQuery(Byte[], ResultCallback<PerformerQueryCriteria>)` |
| 13571 | `Library::SerializeWorkQuery(WorkQueryCriteria, ResultCallback<Byte[]>)` |
| 13699 | `Library::DeserializeWorkQuery(Byte[], ResultCallback<WorkQueryCriteria>)` |
| 12035 | `Library::SerializeTagQuery(TagQueryCriteria, ResultCallback<Byte[]>)` |
| 12163 | `Library::DeserializeTagQuery(Byte[], ResultCallback<TagQueryCriteria>)` |

#### Library — Artist Page "OneBox" Methods

All take `(PerformerLite slot_ref, NavContext Sooid)` as arguments (see §11).

| schema_ref | Method |
|-----------|--------|
| 1156 | `GetOneBoxPerformerTopTracksV2` |
| 15875 | `GetOneBoxPerformerRecommendedAlbums` |
| 260 | `GetOneBoxComposerWorksByForm` |
| 900 | `GetOneBoxPerformerNotableBandMembers` |
| 772 | `GetOneBoxPerformerFeaturedCollaboration` |
| 15363 | `GetOneBoxSimilarComposers` |
| 15235 | `GetOneBoxSimilarPerformers` — 3 args: + `IList<string>` languages |
| 15747 | `GetOneBoxPerformerNewReleases` |
| 5893 | `GetOneBoxHeydayAlbumsLocalized` — 3 args: + `string` language |
| 644 | `GetOneBoxPerformerFeaturedCoveredPerformer` |
| 16131 | `GetOneBoxComposerTopConductors` |
| 16003 | `GetOneBoxComposerTopPerformers` |
| 516 | `GetOneBoxPerformerAlsoFromLocalized` — 3 args: + `string` language |

#### Library — Album Page "OneBox" Methods

All take `(AlbumLite slot_ref, NavContext Sooid)`.

| schema_ref | Method |
|-----------|--------|
| 1796 | `GetOneBoxAlbumNewReleases` |
| 1540 | `GetOneBoxAlbumMoreFromArtist` |
| 1924 | `GetOneBoxAlbumMoreFromCollaborators` |
| 1284 | `GetOneBoxSimilarAlbums` |
| 15619 | `GetOneBoxAlbumSimilarPerformers` — 3 args: + `IList<string>` languages |
| 2052 | `GetOneBoxMoreFromGenre` |

#### Library — Browse Methods

| schema_ref | Method |
|-----------|--------|
| 14339 | `Library::BrowsePerformerAlbums(Profile, PerformerLite, AlbumBrowserSpec, ResultCallback<PerformerAlbumsBrowser>)` |
| 14851 | `Library::BrowsePerformerTracks(Profile, PerformerLite, TrackBrowserSpec, ResultCallback<PerformerTracksBrowser>)` |
| 14595 | `Library::BrowsePerformerWorks(Profile, PerformerLite, WorkBrowserSpec, ResultCallback<PerformerWorksBrowser>)` |

#### Object Methods

| schema_ref | Method |
|-----------|--------|
| 1158 | `Album::GetAlbums(Sooid, MediaSource, GetAlbumsMode, PerformerAlbumQueryCriteria, ResultCallback<Query<AlbumLite>>)` |
| 1286 | `Album::GetWorkCounts(GetWorkCountsMode, bool, ResultCallback<DataList<WorkCounts>>)` |
| 2310 | `Performer::Destroy()` |
| 15112 | `PerformerAlbumsBrowser::Discard()` |
| 14088 | `PerformerTracksBrowser::Discard()` |

#### Tidal Integration (21 methods)

| schema_ref | Method |
|-----------|--------|
| 16263 | `Tidal::GetHistoryMixes(int, int, ...)` |
| 16135 | `Tidal::GetDailyMixes(int, int, ...)` |
| 14983 | `Tidal::GetFavoriteArtists(int, int, ...)` |
| 14855 | `Tidal::GetFavoriteAlbums(int, int, ...)` |
| 15111 | `Tidal::GetFavoriteTracks(int, int, ...)` |
| 13447 | `Tidal::GetNewAlbums(int, int, ...)` |
| 13831 | `Tidal::GetNewTracks(int, int, ...)` |
| 12679 | `Tidal::GetNewPlaylists(int, int, ...)` |
| 13575 | `Tidal::GetRecommendedAlbums(int, int, ...)` |
| 13959 | `Tidal::GetRecommendedTracks(int, int, ...)` |
| 12807 | `Tidal::GetRecommendedPlaylists(int, int, ...)` |
| 13191 | `Tidal::GetPopularPlaylists(int, int, ...)` |
| 13319 | `Tidal::GetEssentialPlaylists(int, int, ...)` |
| 13703 | `Tidal::GetTopAlbums(int, int, ...)` |
| 14087 | `Tidal::GetTopTracks(int, int, ...)` |
| 14599 | `Tidal::GetRisingAlbums(int, int, ...)` |
| 14727 | `Tidal::GetRisingTracks(int, int, ...)` |
| 15879 | `Tidal::GetMoods(ResultCallback<IList<TidalMood>>)` |
| 14343 | `Tidal::GetRecentlyUpdatedPlaylists(int, int, ...)` |
| 14471 | `Tidal::GetForgottenFavoritePlaylists(int, int, ...)` |
| 14215 | `Tidal::GetHiResHeadphoneClassicsPlaylists(int, int, ...)` |
| 15495 | `Tidal::GetGenres(ResultCallback<IList<TidalGenre>>)` |

#### Misc

| schema_ref | Method |
|-----------|--------|
| 35 | `Messaging::GetMessages(ResultCallback)` |
| 1 | `ClientData::Put(string, string)` |
| 8 | `Broker::SetRemoteLocalTimeZone(string, double)` |
| 136 | `Songkick::GetArtistEvents(long, ResultCallback<SongkickArtistEvents>)` |
| 2181 | `Library::NotifyLongNav(Sooid, string, Sooid)` |

---

## 8. Type Schema System (0x07)

Type schemas define .NET types used in the protocol. Sent in bulk during connection
setup (~100KB, ~139 schemas) and before first responses using new types.

### Schema Message Format

```
07 <BE:content_len>
  <LE:type_id>
  <BE:name_len> <type_name_utf8>
  <field_count>
  <BE:desc_len_1> "<field_type> <DeclaringType::FieldName>"
  [<type_tag> <BE:desc_len_N> "<field_type> <DeclaringType::FieldName>"]...
  <trailing_tag>
```

### type_tag Off-by-One

The `type_tag` byte **before** field[i]'s descriptor describes the serialization
format for field[**i-1**], not field[i]:

```
raw_tags[0] = None        (first field has no preceding tag)
raw_tags[1] → describes field[0]
raw_tags[2] → describes field[1]
...
trailing_tag → describes last field
```

### Key Type Schemas

| type_id | Name | Fields |
|---------|------|--------|
| 10499 | PerformerLite | 50 fields |
| 8963 | AlbumLite | 60 fields |
| 11267 | Performer | full performer object |
| 84 | LocalizedTextLookup | localized names |
| 85 | LocalizedDescriptionText | biography/review text |
| 86 | LocalizedDescriptionContainer | biography wrapper |
| 63 | PersistentPerformerId | external IDs |

Generic containers like `DataList<T>` have their own type_id but no fields — they
terminate immediately with `0x00`.

---

## 9. Serialization Format

### Type Tags

| Tag | .NET Type | Encoding | Size |
|-----|-----------|----------|------|
| `0x00` | int | BE varint | 1–5b |
| `0x01` | long | BE varint | 1–8b |
| `0x02` | bool | single byte (`0x00`/`0x01`) | 1b |
| `0x03` | Guid | 16 raw bytes | 16b |
| `0x08` | DateTime | 8-byte LE int64 ticks | 8b |
| `0x09` | enum | BE varint | 1–5b |
| `0x0a` | int? | `01` + BE varint \| `00` (null) | 1–6b |
| `0x0b` | long? | `01` + BE varint \| `00` (null) | 1–9b |
| `0x0d` | Sooid? | `01` + sooid \| `00` (null) | 1–30b |
| `0x0e` | IList\<T\> | BE count + items | var |
| `0x0f` | double? | `01` + 8-byte LE double \| `00` (null) | 1 or 9b |
| `0x12` | DateTime? | `01` + 8-byte LE int64 \| `00` (null) | 1 or 9b |
| `0x14` | string | BE len + UTF-8 | var |
| `0x17` | object | dual mode (see below) | var |
| `0x18` | inline obj | BE len + raw data (no type_id) | var |

### Object Tag (0x17) — Dual Mode

| First byte | Mode | Format |
|-----------|------|--------|
| `0x00` | null | no more data |
| `0x01` | inline | `01 <LE:type_id> <BE:obj_len> <field_data>` |
| `≥0x02` | slot ref | `<BE:slot_ref>` (references another proactive object) |

---

## 10. Sooid Type System

A Sooid is a tagged entity reference. Format:
```
<BE:total_length> <type_prefix:2 bytes> <content>
```

### Known Prefixes

| Prefix | Type | Content format | Example |
|--------|------|----------------|---------|
| `bf 00` | Rovi performer ID | ASCII digits | `08 bf 00 "760316"` → Arcade Fire |
| `7a 00` | AllMusic artist ID | ASCII MN* | `0e 7a 00 "MN0002811293"` |
| `79 00` | AllMusic work ID | ASCII MW* | `0e 79 00 "MW0002010991"` |
| `a7 00` | Tidal artist ID | ASCII digits | `09 a7 00 "5707472"` |
| `c9 00` | Qobuz artist ID | ASCII digits | `09 c9 00 "1221675"` |
| `ae 01` | Binary GUID | 16 raw bytes | `12 ae 01 <16 bytes>` |
| `5e 01` | Roon entity GUID | 16 raw bytes | Internal identifier |
| `ce 00` | Roon internal hash | 18-char alphanumeric | `14 ce 00 "CtKCShOex-o4bbz98o"` |
| `3f 01` | Navigation context | 16-byte GUID | Used in NotifyLongNav |

---

## 11. Proactive Data Model

Library data is **not** automatically pushed. Data arrives via two channels:

- **DATA (0x03)**: Bulk proactive objects (20K+ messages per artist page navigation)
- **SHORT_ACK (0x05)**: Incremental object updates

Both use the same content format:
```
<BE:slot_ref> <LE:type_id> <tagged_fields>
```

- `slot_ref`: identifies which object is being updated
- `type_id`: LE varint matching a TYPE_SCHEMA definition
- `tagged_fields`: field data using serialization format from §9

### Subscription Trigger

To receive library data, the client must send **NotifyLongNav** (fire-and-forget
DATA, schema_ref 2181):

```
03 <BE:content_len>
  82 3e                     # method_marker 7938
  85 11                     # schema_ref 2181
  12 3f 01 <16-byte GUID>  # arg 1: NavContext Sooid
  09 "performer"            # arg 2: entity type string
  08 bf 00 "760316"         # arg 3: entity Sooid (Rovi ID)
```

This triggers a burst of 100–200+ proactive messages for the requested artist,
including PerformerLite, AlbumLite, Image, TrackLite, GenreLite, TagLite, etc.

### OneBox Calls

After NotifyLongNav, the client sends ~13 OneBox RPC calls for an artist page.
All take the same base arguments:

```
<BE:slot_ref> <Sooid: 12 3f 01 <16-byte NavContext GUID>>
```

The `slot_ref` references a PerformerLite or AlbumLite object received via
proactive data. OneBox responses are small (11–29 bytes) — they trigger
additional proactive data delivery.

Localized variants add a third argument: `<BE:lang_len> <lang>` (e.g., `"en"`).
SimilarPerformers adds: `<IList<string>: languages>`.

### Flow Control

Client sends SUB_ACK every ~1 second: `41 <update_count> 00`.
This tells the server it can send more updates.

### Artist Page Full Sequence

1. Send language preferences (DATA)
2. Send NotifyLongNav (DATA, fire-and-forget)
3. Send 4 SerializeQuery RPCs
4. Send 13 OneBox RPCs (parallel)
5. Send 3 Browse RPCs
6. Send GetLocalizedEntityText (biography)
7. Send GetArtistEvents (Songkick)
8. On navigate-away: Performer::Destroy + Discard calls

---

## 12. Biography / Text Retrieval

### GetLocalizedEntityText (schema_ref 7173)

#### Request Arguments

```
<Sooid: entity_id> <separator: b6 e2 7a> <BE:text_type_len> <text_type>
  42 <source_count> [<BE:source_len> <source>]...
```

| Field | Description |
|-------|-------------|
| entity_id | Sooid: `bf 00` + Rovi ID for performer, `79 00` + AllMusic ID for album |
| separator | Always `b6 e2 7a` |
| text_type | `"biography"`, `"review"`, or `"description"` |
| `42` | Field marker |
| sources | `["Rovi-albums:en", "Wikipedia:en", "Rovi-artists:en", "Rovi-compositions:en"]` |

#### Response (LocalizedDescriptionContainer)

```
<item_count> [01 <BE:type_ref> <BE:item_size> <fields> 00]...
```

Each item has tagged fields:

| Tag | Field | Example |
|-----|-------|---------|
| `01` | Source | "Wikipedia", "Rovi-artists" |
| `02` | Language | "en" |
| `03` | Text | Full biography text (up to ~38K chars) |
| `04` | Author | "Andrew Leahey" |
| `05` | SourceUrl | "https://en.wikipedia.org/wiki/Arcade_Fire" |
| `00` | End marker | |

### Inline Links

Biography text contains markdown-style links: `[Win Butler](5451102)`.
These numeric IDs are **Roon-internal entity IDs**, not Rovi performer IDs.
To navigate to a linked artist, look up by name in proactive data rather than
using the link ID directly.

### Multi-Artist Credits

Artist names may contain multiple artists separated by ` / `:
```
"The Dave Brubeck Quartet / Dave Brubeck / Paul Desmond"
```

When resolving biographies, split on ` / ` and try each part in order.
The first match (group) may have no biography — fall through to individuals.

### External ID Resolution

When an artist has no Rovi ID (`bf 00`), try AllMusic ID (`7a 00`) instead.
The AllMusic ID can also be used with GetLocalizedEntityText.

---

## 13. PersistentPerformerId Structure

Used as argument for GetPerformerLite and related methods. Wraps a Core GUID
plus external database IDs.

```
01                          object tag
<LE:type_id=63>             PersistentPerformerId
<BE:object_len>
01 01                       field markers
<16 bytes>                  Core BrokerId (GUID, .NET mixed-endian)
03                          external IDs field marker
<BE:sooid_section_len>
<count>                     number of external IDs
[<BE:sooid_len> <2-byte prefix> <content>]...
00                          terminator
```

A typical performer has 5–7 external IDs: Rovi, AllMusic, Tidal, Qobuz,
Roon entity GUID, Roon internal hashes.

---

## 14. PerformerLite Schema

50 fields. Key fields as delivered in proactive data:

```
long?    RoonPerformerId
long     PerformerId
string   Name
string   Description             ("Montreal indie rockers...")
string   SortKey, FilterKey, LastFirstName
string   BirthPlace, DeathPlace
NullDate BirthDate, DeathDate
enum     PerformerType
Image    Avatar, Photo
int?     AvatarCount, PhotoCount, MainPerformerAlbumCount, WorkCount
double?  PerformerPopularity, ComposerPopularity, Classicalness, Composerness
double?  Conductorness, Ensembleness, Producerness, Performerness, AlbumArtistness
bool     IsIdentified, IsVariousArtists, IsUnknownComposer, IsNameOnly
bool     IsClassicalComposer, IsPerformerInteresting, IsProductionInteresting
bool     IsComposerInteresting, IsExportSupported, HasLegacyImage
object   LocalizedName           (LocalizedTextLookup)
object   PerformerTags, ComposerTags  (DataList<TagLite>)
object   IsFavorite, IsBanned    (ProfileData<bool>)
object   PlayInfo                (ProfileData<PlayInfo>)
object   Broker                  (slot ref)
enum     Source                  (MediaSource)
```

Rovi ID is in the proactive data as field tag `09`:
```
09 <sooid_len> bf 00 <ascii_rovi_id>
```
