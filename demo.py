#!/usr/bin/env python3
"""
Roon Binary Protocol Demo — discover, connect, explore.

Discovers the Roon Core on your network, connects via the native binary
protocol (Sooloos DistributedBroker), and provides an interactive shell
to explore your library.

Usage:
    python -m sooloos.demo

Requires: Python 3.12+, no external dependencies.
Requires: Roon Core reachable on the local network.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import textwrap
import time

from .broker import SooloosBroker, ProactiveTracker
from .discovery import discover_cores, discover_binary_port

log = logging.getLogger(__name__)


def _fmt_duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    m, s = divmod(int(seconds), 60)
    return f"{m}m{s:02d}s"


def _print_header(text: str) -> None:
    print(f"\n\033[1;36m{'─' * 60}\033[0m")
    print(f"\033[1;37m  {text}\033[0m")
    print(f"\033[1;36m{'─' * 60}\033[0m")


def _print_kv(key: str, value: str) -> None:
    print(f"  \033[90m{key:.<30s}\033[0m {value}")


def _print_bio(text: str, width: int = 76) -> None:
    """Print biography text with word wrapping."""
    for line in text.split("\n"):
        if not line.strip():
            print()
            continue
        for wrapped in textwrap.wrap(line, width=width):
            print(f"  {wrapped}")


async def discover() -> tuple[str, int, str]:
    """Discover a Roon Core and its binary protocol port."""
    _print_header("Discovering Roon Core")

    print("  Sending SOOD multicast query...")
    cores = await discover_cores(timeout=5.0)

    if not cores:
        print("\033[31m  No Roon Core found on the network.\033[0m")
        print("  Make sure your Roon Core is running and on the same network.")
        sys.exit(1)

    core = cores[0]
    props = core.all_props or {}
    name = props.get("name", "Unknown")
    _print_kv("Core", name)
    _print_kv("Host", core.host)
    _print_kv("HTTP port", str(core.http_port))
    _print_kv("Core ID", core.unique_id[:8] + "...")

    print(f"\n  Probing binary protocol port...")
    binary_port = await discover_binary_port(core.host, core.http_port)

    if not binary_port:
        print("\033[31m  Could not find binary protocol port.\033[0m")
        sys.exit(1)

    _print_kv("Binary port", str(binary_port))
    return core.host, binary_port, core.unique_id


async def connect_and_explore(host: str, port: int, core_id: str) -> None:
    """Connect to the Core and run the interactive demo."""
    _print_header("Connecting via Binary Protocol")

    broker = SooloosBroker(host=host, port=port, core_id=core_id)
    t0 = time.monotonic()
    await broker.connect()
    dt = time.monotonic() - t0

    stats = broker.conn.stats
    _print_kv("Connected in", f"{dt:.1f}s")
    _print_kv("Type schemas received", str(stats.get("type_schemas", 0)))
    _print_kv("Methods registered", "72")

    # Wait for proactive data to populate performer index
    _print_header("Receiving Proactive Data")
    print("  Waiting for library index (5s)...")
    await asyncio.sleep(5.0)

    tracker = broker.tracker
    _print_kv("Proactive messages", str(tracker.count))
    _print_kv("Tracked performers", str(len(tracker.name_to_slot)))

    if tracker.name_to_slot:
        print(f"\n  \033[1mPerformers in index:\033[0m")
        for name in sorted(tracker.name_to_slot.keys()):
            slot = tracker.name_to_slot[name]
            print(f"    {name:.<40s} slot {slot}")

    # Protocol stats
    _print_header("Protocol Statistics")
    for key in ["msg_0x00", "msg_0x04", "msg_0x08", "parse_errors"]:
        if key in stats:
            label = {
                "msg_0x00": "Heartbeats (0x00)",
                "msg_0x04": "Sub confirmations (0x04)",
                "msg_0x08": "Event notifications (0x08)",
                "parse_errors": "Parse errors",
            }.get(key, key)
            _print_kv(label, str(stats[key]))

    # Interactive loop
    await interactive_loop(broker)

    await broker.close()


async def interactive_loop(broker: SooloosBroker) -> None:
    """Interactive command loop."""
    _print_header("Interactive Mode")
    print(textwrap.dedent("""\
      Commands:
        bio <artist>     Fetch artist biography
        lyrics [track]   Fetch song lyrics (blank = first known track)
        performers       List tracked performers
        tracks           List tracked tracks
        ids <artist>     Show external IDs (Rovi, AllMusic, Tidal, Qobuz)
        stats            Protocol statistics
        wait <seconds>   Wait for more proactive data
        quit             Exit
    """))

    loop = asyncio.get_event_loop()

    while True:
        try:
            line = await loop.run_in_executor(None, lambda: input("\033[1;32mroon>\033[0m "))
        except (EOFError, KeyboardInterrupt):
            print()
            break

        line = line.strip()
        if not line:
            continue

        parts = line.split(maxsplit=1)
        cmd = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""

        if cmd in ("quit", "exit", "q"):
            break

        elif cmd == "performers":
            await cmd_performers(broker)

        elif cmd == "bio":
            if not arg:
                print("  Usage: bio <artist name>")
                continue
            await cmd_biography(broker, arg)

        elif cmd == "lyrics":
            await cmd_lyrics(broker, arg)

        elif cmd == "tracks":
            await cmd_tracks(broker)

        elif cmd == "ids":
            if not arg:
                print("  Usage: ids <artist name>")
                continue
            await cmd_ids(broker, arg)

        elif cmd == "stats":
            await cmd_stats(broker)

        elif cmd == "wait":
            seconds = float(arg) if arg else 10.0
            print(f"  Waiting {seconds:.0f}s for proactive data...")
            before = broker.tracker.count
            await asyncio.sleep(seconds)
            after = broker.tracker.count
            print(f"  Received {after - before} new messages "
                  f"({len(broker.tracker.name_to_slot)} performers tracked)")

        else:
            print(f"  Unknown command: {cmd}")


async def cmd_performers(broker: SooloosBroker) -> None:
    """List all tracked performers."""
    tracker = broker.tracker
    if not tracker.name_to_slot:
        print("  No performers tracked yet. Try: wait 10")
        return
    print(f"\n  \033[1m{len(tracker.name_to_slot)} performers:\033[0m")
    for name in sorted(tracker.name_to_slot.keys()):
        slot = tracker.name_to_slot[name]
        print(f"    {name:.<40s} slot {slot}")
    print()


async def cmd_biography(broker: SooloosBroker, artist: str) -> None:
    """Fetch and display an artist biography."""
    print(f"  Resolving '{artist}'...")

    result = await broker.resolve_performer_biography(artist)

    if not result.blobs:
        # Artist might not be in proactive data yet
        slot = broker.tracker.get_performer_slot(artist)
        if slot is None:
            print(f"  \033[33mArtist '{artist}' not found in proactive data.\033[0m")
            print(f"  Play a track by this artist, then try: wait 5")
        else:
            print(f"  \033[33mNo biography available for '{artist}'.\033[0m")
        return

    for blob in result.blobs:
        print(f"\n  \033[1m── {blob.source} ──\033[0m")
        if blob.author:
            print(f"  \033[90mBy {blob.author}\033[0m")
        if blob.source_url:
            print(f"  \033[90m{blob.source_url}\033[0m")
        print()

        # Show first ~800 chars of biography text
        text = blob.text or ""
        if len(text) > 800:
            _print_bio(text[:800])
            print(f"\n  \033[90m... ({len(text)} chars total)\033[0m")
        else:
            _print_bio(text)
    print()


async def cmd_tracks(broker: SooloosBroker) -> None:
    """List all tracked tracks."""
    tracker = broker.tracker
    if not tracker.track_to_slot:
        print("  No tracks tracked yet. Play music and try: wait 10")
        return
    print(f"\n  \033[1m{len(tracker.track_to_slot)} tracks:\033[0m")
    for title in sorted(tracker.track_to_slot.keys()):
        slot = tracker.track_to_slot[title]
        print(f"    {title:.<50s} slot {slot}")
    print()


async def cmd_lyrics(broker: SooloosBroker, track_arg: str) -> None:
    """Fetch and display song lyrics."""
    tracker = broker.tracker

    if track_arg:
        slot = broker.get_track_slot(track_arg)
        if slot is None:
            print(f"  \033[33mTrack '{track_arg}' not found in proactive data.\033[0m")
            print(f"  Try: tracks")
            return
        track_name = tracker.track_slot_to_name.get(slot, track_arg)
    else:
        # Use first available track
        if not tracker.track_to_slot:
            print("  \033[33mNo tracks in proactive data. Play music and try: wait 10\033[0m")
            return
        track_name = next(iter(tracker.track_slot_to_name.values()))
        slot = tracker.track_to_slot.get(track_name.lower())
        if slot is None:
            slot = next(iter(tracker.track_to_slot.values()))

    print(f"  Fetching lyrics for '{track_name}' (slot {slot})...")
    result = await broker.get_lyrics(slot)

    if not result.text and not result.lrc:
        print(f"  \033[33mNo lyrics available for '{track_name}'.\033[0m")
        return

    if result.text:
        print(f"\n  \033[1m── Lyrics ──\033[0m")
        if result.author:
            print(f"  \033[90mBy {result.author}\033[0m")
        if result.publisher:
            print(f"  \033[90m{result.publisher}\033[0m")
        print()
        _print_bio(result.text)

    if result.lrc and not result.text:
        print(f"\n  \033[1m── Timed Lyrics (LRC) ──\033[0m")
        _print_bio(result.lrc[:500])
        if len(result.lrc) > 500:
            print(f"\n  \033[90m... ({len(result.lrc)} chars total)\033[0m")

    print()


async def cmd_ids(broker: SooloosBroker, artist: str) -> None:
    """Show external IDs for an artist."""
    slot = broker.tracker.get_performer_slot(artist)
    if slot is None:
        print(f"  \033[33mArtist '{artist}' not found in proactive data.\033[0m")
        return

    print(f"  Fetching external IDs for '{artist}' (slot {slot})...")
    ids = await broker.get_performer_external_ids(slot)

    if not ids:
        print(f"  \033[33mNo external IDs returned.\033[0m")
        return

    print()
    for service, ext_id in sorted(ids.items()):
        _print_kv(service, ext_id)
    print()


async def cmd_stats(broker: SooloosBroker) -> None:
    """Show protocol statistics."""
    stats = broker.conn.stats
    tracker = broker.tracker

    print()
    _print_kv("Proactive messages", str(tracker.count))
    _print_kv("Tracked performers", str(len(tracker.name_to_slot)))
    _print_kv("Unique slots", str(len(tracker.slot_to_type)))

    for key, label in [
        ("msg_0x00", "Heartbeats"),
        ("msg_0x04", "Sub confirmations"),
        ("msg_0x08", "Event notifications"),
        ("parse_errors", "Parse errors"),
    ]:
        if key in stats:
            _print_kv(label, str(stats[key]))

    # Type distribution
    type_counts: dict[int, int] = {}
    for obj in tracker.objects:
        if obj.type_id:
            type_counts[obj.type_id] = type_counts.get(obj.type_id, 0) + 1

    if type_counts:
        TYPE_NAMES = {
            10499: "PerformerLite", 8963: "AlbumLite", 9987: "TrackLite",
            11267: "Performer", 10243: "PerformanceLite",
        }
        print(f"\n  \033[1mProactive data by type:\033[0m")
        for type_id, count in sorted(type_counts.items(), key=lambda x: -x[1])[:15]:
            name = TYPE_NAMES.get(type_id, f"type_{type_id}")
            print(f"    {name:.<35s} {count}")
    print()


async def main() -> None:
    """Main entry point."""
    # Minimal logging — only warnings unless DEBUG
    level = logging.DEBUG if "--verbose" in sys.argv else logging.WARNING
    logging.basicConfig(level=level, format="%(levelname)s %(name)s: %(message)s")

    print("\033[1;37m")
    print("  ╔══════════════════════════════════════╗")
    print("  ║   Roon Binary Protocol Explorer      ║")
    print("  ║   Sooloos DistributedBroker Client    ║")
    print("  ╚══════════════════════════════════════╝")
    print("\033[0m")

    host, port, core_id = await discover()

    try:
        await connect_and_explore(host, port, core_id)
    except KeyboardInterrupt:
        print("\n  Bye.")


if __name__ == "__main__":
    asyncio.run(main())
