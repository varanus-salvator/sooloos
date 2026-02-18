# Unknowns & Uncertainties

What we don't (yet) know. Items move to RESOLVED as they get verified.

---

## Enum Ordinals

We derived enum value names from Roon's public metadata model docs, but the
numeric ordinals are **assumed** to be zero-indexed in documentation order.
Wrong ordinals = wrong field values in decoded proactive data.

| Enum | Assumed Mapping | Verified? |
|------|----------------|-----------|
| `AlbumType` | 0=Main, 1=Single, 2=Other, 3=Unknown, 4=ExtendedPlay, 5=Soundtrack | NO |
| `PerformerType` | 0=Individual, 1=Group | NO |
| `CreditType` | 0=MainPerformer, 1=Performer, 2=Ensemble, 3=Composer, 4=Conductor, 5=Production | NO |
| `MediaSource` | unknown values entirely | NO |
| `InstrumentationElementType` | unknown values entirely | NO |

**How to verify:** Capture proactive PerformerLite/AlbumLite data, cross-reference
enum field values with known entities (e.g., a known solo artist should have
PerformerType=Individual, a known EP should have AlbumType=ExtendedPlay).

---

## Sooid Prefixes

| Prefix | Maps To | Source | Verified? |
|--------|---------|--------|-----------|
| `bf 00` | Rovi performer ID | Captured RPC calls | YES |
| `7a 00` | AllMusic artist (MN*) | Captured RPC calls | YES |
| `79 00` | AllMusic work (MW*) | Captured RPC calls | YES |
| `a7 00` | Tidal | Schema field names + pattern | NO — never seen in capture |
| `c9 00` | Qobuz | Schema field names + pattern | NO — never seen in capture |
| `cb 00` | KKBox | Guessed from adjacent byte range | NO — pure guess |
| `ae 01` | Broker GUID | Captured data | YES |
| `5e 01` | Roon entity | Captured data | YES |
| `ce 00` | Roon hash | Captured data | YES |
| `3f 01` | Nav context | Captured RPC calls | YES |

**How to verify:** Connect to a Core with active Tidal/Qobuz/KKBox subscriptions,
trigger proactive data for streaming content, inspect Sooid fields.

---

## Serialization Type Tags

Known tags from observation:

| Tag | Type | Confident? |
|-----|------|-----------|
| 0x00 | int (BE varint) | YES |
| 0x01 | long (BE varint) | YES |
| 0x02 | bool (1 byte) | YES |
| 0x03 | GUID (16 bytes) | YES |
| 0x08 | DateTime (8 bytes LE int64 ticks) | YES |
| 0x09 | enum (BE varint) | YES |
| 0x0a | int? (nullable) | YES |
| 0x0b | long? (nullable) | YES |
| 0x0d | Sooid? (nullable) | YES |
| 0x0e | IList\<T\> | YES |
| 0x0f | double? (nullable) | YES |
| 0x12 | DateTime? (nullable) | YES |
| 0x14 | string (BE len + UTF-8) | YES |
| 0x17 | object ref (inline/slot_ref/null) | YES |
| 0x18 | inline object (no type_id) | YES — but can't parse content |

**Gaps:** Tags 0x04–0x07, 0x0c, 0x10–0x11, 0x13, 0x15–0x16, 0x19+ are
**never observed**. Unknown whether they exist in the protocol or are simply
unused by current type schemas.

---

## Inline Objects (0x18)

When a field has type_tag 0x18, we extract raw bytes but **cannot parse the
content** because there's no embedded type_id. These are dumped as hex.

Affected types include `Sooloos.NullDate`, `Sooloos.Broker.Api.Image`,
`Sooloos.Broker.Api.Instrumentation`, `Sooloos.YearRange`, and others
starting with `Sooloos.*`.

**How to resolve:** For each inline type, we need to determine its internal
field layout by matching extracted hex bytes against known entity values
(e.g., decode Image inline data for an album with known artwork).

---

## Response Parsing

| RPC Method | Can Send? | Can Parse Response? |
|-----------|-----------|-------------------|
| GetLocalizedEntityText (biography/review) | YES | YES — via deserializer.py |
| GetPersistentPerformerId (external IDs) | YES | PARTIAL — byte scanning heuristic |
| GetLyrics | YES | PARTIAL — string extraction heuristic |
| OneBox: TopTracks | YES | NO — raw bytes returned |
| OneBox: RecommendedAlbums | YES | NO — raw bytes returned |
| OneBox: SimilarPerformers | YES | NO — raw bytes returned |
| OneBox: (all 13 methods) | YES | NO — raw bytes returned |
| NotifyLongNav | YES (fire-and-forget) | N/A |

**Heuristic parsers at risk:**
- `get_performer_external_ids`: scans raw bytes for Sooid prefixes, extracts
  alphanumeric chars after prefix. Fragile if response structure changes.
- `get_lyrics`: scans for varint-prefixed UTF-8 strings, assigns positionally
  (Text, LRC, Author, Publisher). No schema-based parsing.

---

## Protocol Constants

| Constant | Value | Purpose | Understood? |
|----------|-------|---------|------------|
| Method marker | 7938 (LE varint) | Prefixes every RPC call | YES |
| ConnectRequest template | 231 bytes | Handshake initiation | PARTIAL — extracted from Mac client capture |
| PostConnect packet | `420210bcd36e...` (19 bytes) | Sent after connect | NO — purpose unknown |
| Keepalive rotation | [7,4,1,2,5,3,8,9,6] | 9-channel heartbeat cycle | NO — observed pattern, reason unknown |
| Protocol version | "28" | Embedded in ConnectRequest | YES — but may change with Roon updates |
| Separator bytes | `\xb6\xe2\x7a` in text calls | Between sooid and text_type | NO — meaning unclear |
| Separator byte | `0x42` in text calls | Before source list | NO — meaning unclear |
| Item pattern | `0x01 0x55` in biography response | Type ref for DataList items | PARTIAL — observed, not derived |

---

## Message Types

| Byte | Name | Understood? |
|------|------|------------|
| 0x00 | HEARTBEAT (or null?) | NO — single byte, purpose unclear |
| 0x03 | DATA (proactive push) | YES |
| 0x04 | SUB_CONFIRM | NO — logged to unknown_protocol.log |
| 0x05 | SHORT_ACK (proactive object) | YES |
| 0x06 | METHOD_REG | YES |
| 0x07 | TYPE_SCHEMA | YES |
| 0x08 | EVENT_NOTIFY | PARTIAL — extracted method names like `DeviceDb::ProductChanged` |
| 0x41 | SUB_ACK | PARTIAL |
| 0x42 | POST_CONNECT | YES |
| 0x43 | RPC_CALL | YES |
| 0x46 | RESP_ACK | YES |
| 0x47 | CONNECT_REQ | YES |
| 0x80 | SERVER_RESP | PARTIAL |
| 0xC0 | RPC_RESPONSE | YES |

---

## Full Entity Types (RPC-only)

We've identified these from type_schemas.json but **never fetched or decoded
them via RPC**:

| Type | ID | Fields | Ever Fetched? |
|------|-----|--------|--------------|
| Performer (full) | 11267 | 89 | NO |
| Album (full) | 10119 | 92 | NO |
| Track (full) | 11139 | 64 | NO |
| Work (full) | 10755 | 35 | NO |
| Performance (full) | 10371 | 16 | NO |

These contain relationships (Related Performers, Credits, Review, Parts)
that would give us the richest data, but we don't know which RPC methods
return them or how to request them.

---

## Performer Relationships

The public metadata model lists 21+ relationship types on Performer:
`MemberOf`, `Members`, `Conducted`, `Conductors`, `Founded`, `Founders`,
`AlsoPerformedAs`, `SimilarTo`, `ComposerSimilarTo`, `Influenced`,
`Followed`, `CollaboratorWith`, `IsAssociatedWith`, `StudiedWith`,
`RelativeOf`, `SiblingOf`, `ChildOf`, `ParentOf`, `GrandparentOf`,
`GrandchildOf`, `MarriedTo`.

We've confirmed these exist as field names in the Full Performer schema
(11267) but have **never decoded actual relationship data**.

---

## Request ID Encoding

All captured request IDs are < 128 (single-byte varint). Code uses BE varint
encoding. For values >= 128, LE and BE produce different bytes. **Unverified**
which encoding the server expects for larger IDs (long sessions).

---

## RESOLVED

Items that were uncertain but are now confirmed:

_(none yet)_
