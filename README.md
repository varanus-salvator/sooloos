# Sooloos — Roon Binary Protocol Library

Python library for Roon's native binary protocol (Sooloos DistributedBroker).

Connects directly to a Roon Core over TCP, bypassing the WebSocket/Moo extension API. This enables access to features not available through the official API: artist biographies, song lyrics, external IDs, and the full proactive data stream.

## Features

- **Auto-discovery** — finds your Roon Core via SOOD multicast
- **Full connection lifecycle** — handshake, 72 method registrations, 9-channel keepalives
- **Proactive data decoder** — 78+ object types, 99.3% decode rate
- **Artist biographies** — text, source attribution, and URLs
- **Song lyrics** — plain text and LRC (timed) formats
- **External IDs** — Rovi, AllMusic, Tidal, Qobuz identifiers
- **Interactive demo** — explore your library from the command line

## Quick Start

```bash
# Run the interactive explorer (discovers your Core automatically)
python -m sooloos

# Or use as a library
python -c "
import asyncio
from sooloos.demo import discover, connect_and_explore
asyncio.run(discover())
"
```

### Interactive Commands

```
bio <artist>     Fetch artist biography
lyrics [track]   Fetch song lyrics
performers       List tracked performers
tracks           List tracked tracks
ids <artist>     Show external IDs (Rovi, AllMusic, Tidal, Qobuz)
stats            Protocol statistics
wait <seconds>   Wait for more proactive data
quit             Exit
```

## Requirements

- Python 3.12+
- No external dependencies (stdlib only)
- Roon Core reachable on the local network

## Library Usage

```python
import asyncio
from sooloos.broker import SooloosBroker
from sooloos.discovery import discover_cores, discover_binary_port

async def main():
    # Discover Core
    cores = await discover_cores()
    core = cores[0]
    port = await discover_binary_port(core.host, core.http_port)

    # Connect
    broker = SooloosBroker(
        host=core.host, port=port, core_id=core.unique_id
    )
    await broker.connect()

    # Wait for proactive data to populate the index
    await asyncio.sleep(5)

    # Fetch a biography
    bio = await broker.resolve_performer_biography("Radiohead")
    for blob in bio.blobs:
        print(f"[{blob.source}] {blob.text[:200]}...")

    await broker.close()

asyncio.run(main())
```

## HTTP Service

A built-in HTTP service exposes biography data over localhost:

```bash
python -m sooloos.service

# In another terminal:
curl http://127.0.0.1:18795/status
curl 'http://127.0.0.1:18795/biography?artist=Radiohead'
```

## Protocol Documentation

- [roon-binary-protocol.md](roon-binary-protocol.md) — Protocol specification
- [roon-protocol-research-log.md](roon-protocol-research-log.md) — Research notes and findings

## Tests

```bash
# Offline tests (no Core needed)
python -m pytest tests/ -v -k "not live"

# Live tests (requires reachable Core)
python -m pytest tests/ -v -s
```

## Legal

This library was developed through clean-room reverse engineering for interoperability purposes. Under the EU Software Directive (2009/24/EC, Articles 5-6), reverse engineering for interoperability is a mandatory right that cannot be overridden by license terms.

## License

MIT
