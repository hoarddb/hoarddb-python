# SPDX-License-Identifier: Apache-2.0
"""The live test of unit 14: the contract step file, run once with the asyncio client and once with
the blocking client, against a real three-node ring, and every row called exactly once. It is
skipped with the way to start the ring when HOARDDB_LIVE_ADDRS is unset, so the rest of the suite
runs on a machine that has no servers; scripts/live-ring.sh starts the three nodes, joins them and
sets the variables.

The addresses are the driver ports of the ring's members. HOARDDB_LIVE_PASSWORD is the root
password; the client pins a key, so either HOARDDB_LIVE_KNOWN_SERVERS (the client's known-servers
file, one ``host:port <64 hex>`` line per member) or HOARDDB_LIVE_FINGERPRINT (the dialled node's
``SHA256:...``) must be set too. Without one of them the dial has nothing to check the self-signed
certificate against, and the test says so instead of trusting whatever answers.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import ringcontract
from aiokit import aio

LIVE = os.environ.get("HOARDDB_LIVE_ADDRS", "").strip()

SKIP = (
    "HOARDDB_LIVE_ADDRS is not set, so there is no ring to call: this test calls every public "
    "method of the ring clients against a real three-node ring. Start one and run it with "
    "'scripts/live-ring.sh -- python -m pytest -q tests/test_ring_live.py', or set "
    "HOARDDB_LIVE_ADDRS to the members' driver addresses (comma separated host:port), with "
    "HOARDDB_LIVE_PASSWORD and HOARDDB_LIVE_KNOWN_SERVERS or HOARDDB_LIVE_FINGERPRINT"
)

pytestmark = pytest.mark.skipif(not LIVE, reason=SKIP)

# The unit names a three-node ring; a run against fewer members would not exercise the routing the
# rows go through.
MEMBERS = 3


def live() -> ringcontract.Live:
    """The ring the environment names, or the reason it cannot be dialled."""
    addresses = [address.strip() for address in LIVE.split(",") if address.strip()]
    assert addresses, f"HOARDDB_LIVE_ADDRS is {LIVE!r}, which holds no address"
    password = os.environ.get("HOARDDB_LIVE_PASSWORD", "")
    assert password, (
        "HOARDDB_LIVE_ADDRS is set and HOARDDB_LIVE_PASSWORD is not: set it to the root password "
        "the ring was started with"
    )
    known = os.environ.get("HOARDDB_LIVE_KNOWN_SERVERS", "").strip()
    fingerprint = os.environ.get("HOARDDB_LIVE_FINGERPRINT", "").strip()
    assert known or fingerprint, (
        "neither HOARDDB_LIVE_KNOWN_SERVERS nor HOARDDB_LIVE_FINGERPRINT is set: the client "
        "refuses a self-signed server it cannot check. Write the members' keys in a known-servers "
        "file (host:port <64 hex> per line) and set that variable, or set the dialled node's "
        "SHA256:... as HOARDDB_LIVE_FINGERPRINT"
    )
    return ringcontract.Live(
        address=addresses[0],
        user=os.environ.get("HOARDDB_LIVE_USER", "admin"),
        password=password,
        fingerprint=fingerprint or None,
        known_servers=Path(known) if known else None,
    )


@aio
async def test_every_public_method_is_called_once() -> None:
    ring = live()
    for leg in ringcontract.LEGS:
        scene = await ringcontract.run_leg(leg, ring)
        assert scene.ran == ringcontract.expected(leg), (
            f"{leg}: the run called {scene.ran}; the contract names {ringcontract.expected(leg)}"
        )
        assert len(set(scene.ran)) == len(scene.ran), f"{leg}: a method was called by two rows"
        members = scene.topology.members if scene.topology is not None else []
        assert len(members) >= MEMBERS, (
            f"{leg}: the ring replied with {len(members)} member(s), and the contract runs against "
            f"a cluster of {MEMBERS}. Start one with scripts/live-ring.sh"
        )
