"""
Live discovery tests — requires a Roon Core on the network.

Run with: python -m pytest sooloos/tests/test_discovery.py -v -s
"""

from __future__ import annotations

import asyncio
import os

import pytest

from sooloos.discovery import discover_binary_port, discover_cores

KNOWN_CORE_IP = os.environ.get("ROON_CORE_IP", "")
KNOWN_HTTP_PORT = int(os.environ.get("ROON_HTTP_PORT", "9330"))
KNOWN_BINARY_PORT = int(os.environ.get("ROON_CORE_PORT", "9332"))


@pytest.mark.asyncio
async def test_discover_cores():
    """Discover Roon Cores via SOOD multicast."""
    cores = await discover_cores(timeout=3.0)
    print(f"\nDiscovered {len(cores)} core(s):")
    for core in cores:
        print(f"  {core.host}:{core.http_port} id={core.unique_id}")
        print(f"  All props: {core.all_props}")
    assert len(cores) >= 1, "No cores found — is the Roon Core running?"


@pytest.mark.asyncio
async def test_discover_binary_port():
    """Discover the binary protocol port by probing."""
    port = await discover_binary_port(KNOWN_CORE_IP, KNOWN_HTTP_PORT)
    print(f"\nBinary port: {port}")
    assert port == KNOWN_BINARY_PORT


@pytest.mark.asyncio
async def test_probe_wrong_port():
    """Probing a non-binary port should fail gracefully."""
    port = await discover_binary_port(KNOWN_CORE_IP, 12345)
    # Should not find binary protocol on random ports
    # (unless one of the candidates happens to work)
    print(f"\nBinary port from wrong base: {port}")
