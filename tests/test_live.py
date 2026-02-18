"""
Live integration test — connects to a real Roon Core.

Run with: python -m pytest sooloos/tests/test_live.py -v -s

Requires a Roon Core reachable on the local network.
Override with env vars: ROON_CORE_IP, ROON_CORE_PORT, ROON_CORE_ID
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path

import pytest
import pytest_asyncio

from sooloos.broker import SooloosBroker
from sooloos.discovery import discover_cores, discover_binary_port

logging.basicConfig(level=logging.DEBUG, stream=sys.stderr)


async def _resolve_core():
    """Resolve Core connection details from env vars or auto-discovery."""
    ip = os.environ.get("ROON_CORE_IP")
    port = os.environ.get("ROON_CORE_PORT")
    core_id = os.environ.get("ROON_CORE_ID")
    if ip and port and core_id:
        return ip, int(port), core_id
    cores = await discover_cores(timeout=5.0)
    if not cores:
        pytest.skip("No Roon Core found on the network")
    core = cores[0]
    binary_port = await discover_binary_port(core.host, core.http_port)
    if not binary_port:
        pytest.skip("Could not discover binary port")
    return core.host, binary_port, core.unique_id


@pytest_asyncio.fixture
async def broker():
    ip, port, core_id = await _resolve_core()
    b = SooloosBroker(host=ip, port=port, core_id=core_id)
    await b.connect()
    yield b
    await b.close()


@pytest.mark.asyncio
async def test_fetch_arcade_fire_biography(broker):
    """Fetch Arcade Fire biography (Rovi ID 760316)."""
    result = await broker.get_artist_biography("760316")
    assert len(result.blobs) >= 1

    # Should have a Wikipedia blob
    wiki = next((b for b in result.blobs if b.source == "Wikipedia"), None)
    assert wiki is not None, f"No Wikipedia blob found, sources: {[b.source for b in result.blobs]}"
    assert wiki.language == "en"
    assert "Arcade Fire" in wiki.text
    assert wiki.source_url is not None

    print(f"\nWikipedia blob: {len(wiki.text)} chars")
    print(f"First 200 chars: {wiki.text[:200]}")
    print(f"Source URL: {wiki.source_url}")

    # Check for Rovi blob
    rovi = next((b for b in result.blobs if b.source == "Rovi-artists"), None)
    if rovi:
        print(f"\nRovi blob: {len(rovi.text)} chars")
        print(f"Author: {rovi.author}")
