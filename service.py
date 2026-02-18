"""
HTTP microservice for Roon artist biographies.

Maintains a persistent connection to the Roon Core's binary protocol.
Resolves artist names to Rovi IDs via proactive data (PerformerLite pushed
during track transitions) and GetPersistentPerformerId RPC — NO external
services, everything goes through Roon's native binary protocol.

Endpoints:
    GET /biography?artist=<name>  → JSON biography
    GET /status                   → JSON connection status

Usage:
    python -m sooloos.service
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from collections import OrderedDict
from urllib.parse import parse_qs, urlparse

from .broker import SooloosBroker
from .discovery import discover_binary_port, discover_cores

LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = 18795
CACHE_MAX = 128

log = logging.getLogger(__name__)


class BiographyCache(OrderedDict):
    """Simple LRU cache for biography results."""

    def __init__(self, maxsize: int = CACHE_MAX):
        super().__init__()
        self.maxsize = maxsize

    def get_or_none(self, key: str) -> dict | None:
        if key in self:
            self.move_to_end(key)
            return self[key]
        return None

    def put(self, key: str, value: dict) -> None:
        self[key] = value
        if len(self) > self.maxsize:
            self.popitem(last=False)


class RoonBiographyService:
    """Manages the Roon binary connection and serves biography requests.

    Pipeline (100% Roon-native):
        1. Proactive data from track transitions → PerformerLite → slot_ref
        2. GetPersistentPerformerId(slot_ref) → Rovi ID
        3. GetLocalizedEntityText(rovi_id) → biography text
    """

    def __init__(self) -> None:
        self.broker: SooloosBroker | None = None
        self.cache = BiographyCache()
        self.rovi_cache: dict[str, str] = {}  # artist name (lower) → rovi_id
        self.connected = False

    async def start(self) -> None:
        """Discover Roon Core and connect."""
        await self._connect()
        asyncio.create_task(self._reconnect_loop())

    async def _connect(self) -> None:
        """Discover Roon Core and establish binary protocol connection."""
        try:
            cores = await discover_cores(timeout=5.0)
            if not cores:
                log.warning("No Roon Core found via SOOD")
                return

            core = cores[0]
            binary_port = await discover_binary_port(core.host, core.http_port)
            if not binary_port:
                log.warning("Could not find binary protocol port")
                return

            self.broker = SooloosBroker(
                host=core.host, port=binary_port, core_id=core.unique_id
            )
            await self.broker.connect()
            self.connected = True
            log.info(
                "Connected to %s:%d (core %s)",
                core.host, binary_port, core.unique_id,
            )
        except Exception as e:
            log.error("Connection failed: %s", e)
            self.connected = False

    async def _reconnect_loop(self) -> None:
        """Periodically reconnect if disconnected."""
        while True:
            await asyncio.sleep(30)
            if not self.connected:
                log.info("Attempting reconnect...")
                try:
                    await self._connect()
                except Exception as e:
                    log.warning("Reconnect failed: %s", e)

    async def get_biography(self, artist_name: str) -> dict:
        """Look up artist biography via Roon-native binary protocol.

        Pipeline: proactive data → slot_ref → GetPersistentPerformerId
                  → Rovi/AllMusic ID → GetLocalizedEntityText → biography

        For multi-artist strings ("A / B / C"), tries each artist in order
        and returns the first biography found.
        """
        if not self.broker or not self.connected:
            return {"error": "Not connected to Roon Core"}

        cache_key = artist_name.strip().lower()
        cached = self.cache.get_or_none(cache_key)
        if cached is not None:
            return cached

        # Build candidate list: full string + individual parts
        candidates = [artist_name]
        if " / " in artist_name:
            candidates.extend(artist_name.split(" / "))

        last_error = None
        for candidate in candidates:
            result = await self._resolve_and_fetch(candidate)
            if "error" not in result:
                # Cache under the original key too
                self.cache.put(cache_key, result)
                return result
            last_error = result

        return last_error or {"error": "Artist not found", "artist": artist_name}

    async def _resolve_and_fetch(self, artist_name: str) -> dict:
        """Try to resolve a single artist name to a biography."""
        slot = self.broker.tracker.get_performer_slot(artist_name)
        if slot is None:
            return {
                "error": "Artist not found in current library context",
                "artist": artist_name,
            }

        cache_key = artist_name.strip().lower()
        ext_ids = self.rovi_cache.get(cache_key)
        if not ext_ids:
            try:
                ext_ids = await asyncio.wait_for(
                    self.broker.get_performer_external_ids(slot, timeout=10.0),
                    timeout=12.0,
                )
            except Exception as e:
                log.warning("GetPersistentPerformerId failed for '%s': %s",
                            artist_name, e)
                return {"error": f"Failed to resolve performer ID: {e}",
                        "artist": artist_name}

            if not ext_ids:
                return {"error": "No external IDs found for performer",
                        "artist": artist_name}

            self.rovi_cache[cache_key] = ext_ids
            log.info("Resolved '%s' → slot=%d → %s",
                     artist_name, slot, ext_ids)

        return await self._fetch_biography(artist_name, ext_ids)

    async def get_biography_by_id(self, rovi_id: str, artist_name: str = "") -> dict:
        """Look up biography directly by Rovi ID (for biography link navigation).

        Skips proactive data lookup entirely — the link ID from biography text
        IS the Rovi performer ID.
        """
        if not self.broker or not self.connected:
            return {"error": "Not connected to Roon Core"}

        cache_key = f"rovi:{rovi_id}"
        cached = self.cache.get_or_none(cache_key)
        if cached is not None:
            return cached

        ext_ids = {"rovi": rovi_id}
        result = await self._fetch_biography(artist_name or rovi_id, ext_ids)
        if "error" not in result:
            result["lookup"] = "direct_rovi_id"
        return result

    async def _fetch_biography(self, artist_name: str, ext_ids: dict) -> dict:
        """Fetch biography text from Roon given external IDs."""
        cache_key = artist_name.strip().lower()

        try:
            if "rovi" in ext_ids:
                container = await asyncio.wait_for(
                    self.broker.get_artist_biography(
                        ext_ids["rovi"], timeout=15.0
                    ),
                    timeout=20.0,
                )
            elif "allmusic" in ext_ids:
                container = await asyncio.wait_for(
                    self.broker.get_biography_by_allmusic_id(
                        ext_ids["allmusic"], timeout=15.0
                    ),
                    timeout=20.0,
                )
            else:
                return {"error": "No usable ID for biography lookup",
                        "artist": artist_name,
                        "available_ids": list(ext_ids.keys())}
        except Exception as e:
            return {"error": f"Biography fetch failed: {e}"}

        if not container.blobs:
            return {"error": "No biography available", "artist": artist_name}

        # Prefer Wikipedia, then Rovi-artists
        blob = None
        for source_pref in ("Wikipedia", "Rovi-artists", "Rovi-albums"):
            blob = next(
                (b for b in container.blobs if b.source == source_pref), None
            )
            if blob:
                break
        if not blob:
            blob = container.blobs[0]

        result = {
            "text": blob.text or "",
            "source": blob.source or "Unknown",
            "source_url": blob.source_url or "",
            "author": blob.author or "",
            "artist": artist_name,
            "external_ids": ext_ids,
        }
        self.cache.put(cache_key, result)
        return result


# --- Minimal async HTTP server (stdlib only) ---


def _json_response(data: dict, status: int = 200) -> bytes:
    """Build a minimal HTTP response with JSON body."""
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")
    status_text = {200: "OK", 400: "Bad Request", 404: "Not Found", 500: "Error"}
    header = (
        f"HTTP/1.1 {status} {status_text.get(status, 'OK')}\r\n"
        f"Content-Type: application/json; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Access-Control-Allow-Origin: *\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    )
    return header.encode("utf-8") + body


async def _handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    service: RoonBiographyService,
) -> None:
    """Handle a single HTTP request."""
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        if not request_line:
            return

        # Read remaining headers (discard)
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if line in (b"\r\n", b"\n", b""):
                break

        # Parse: "GET /path?query HTTP/1.1\r\n"
        parts = request_line.decode("utf-8", errors="replace").split()
        if len(parts) < 2 or parts[0] != "GET":
            writer.write(_json_response({"error": "Method not allowed"}, 400))
            return

        parsed = urlparse(parts[1])
        path = parsed.path
        query = parse_qs(parsed.query)

        if path == "/biography":
            rovi_id = query.get("id", [""])[0]
            artist = query.get("artist", [""])[0]
            if rovi_id:
                # Direct Rovi ID lookup (from biography link navigation)
                result = await service.get_biography_by_id(rovi_id, artist)
            elif artist:
                result = await service.get_biography(artist)
            else:
                result = {"error": "Missing 'artist' or 'id' parameter"}
            status = 200 if "error" not in result else 404
            writer.write(_json_response(result, status))

        elif path == "/status":
            tracked = 0
            tracker_count = 0
            read_task_alive = False
            conn_stats = {}
            if service.broker:
                tracked = len(service.broker.tracker.name_to_slot)
                tracker_count = service.broker.tracker.count
                if hasattr(service.broker.conn, '_read_task'):
                    read_task_alive = not service.broker.conn._read_task.done()
                conn_stats = dict(service.broker.conn.stats)
            writer.write(_json_response({
                "connected": service.connected,
                "tracked_performers": tracked,
                "proactive_objects": tracker_count,
                "cached_rovi_ids": len(service.rovi_cache),
                "cached_biographies": len(service.cache),
                "read_loop_alive": read_task_alive,
                "connection_stats": conn_stats,
            }))

        elif path == "/performers":
            performers = {}
            type_counts = {}
            if service.broker:
                performers = {
                    name: slot
                    for name, slot in sorted(
                        service.broker.tracker.name_to_slot.items()
                    )
                }
                from collections import Counter
                type_counts = dict(Counter(
                    service.broker.tracker.slot_to_type.values()
                ).most_common(20))
            writer.write(_json_response({
                "performers": performers,
                "rovi_cache": service.rovi_cache,
                "type_id_counts": type_counts,
            }))

        else:
            writer.write(_json_response({"error": "Not found"}, 404))

    except Exception as e:
        log.exception("Request handler error")
        try:
            writer.write(_json_response({"error": str(e)}, 500))
        except Exception:
            pass
    finally:
        try:
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    service = RoonBiographyService()
    await service.start()

    server = await asyncio.start_server(
        lambda r, w: _handle_client(r, w, service),
        LISTEN_HOST,
        LISTEN_PORT,
    )
    log.info("Biography service listening on %s:%d", LISTEN_HOST, LISTEN_PORT)

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
