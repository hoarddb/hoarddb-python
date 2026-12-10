# SPDX-License-Identifier: Apache-2.0
"""A pool over a fake in-process ring server: the pool dials the server through the real
connection, so a login, a TLS handshake and a socket are all real, and a test counts what the
server saw. Node's ring-pool-rig, for the asyncio pool. A real server is unit 14's."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from fakescram import PASSWORD
from hoarddb._core import frame
from hoarddb.ring._connection import RingConnection
from hoarddb.ring._pool import MemberPool, MemberPoolOptions, PoolContext, PoolWarning
from ringserver import FakeConnection, Harness, Ring

OnRing = Callable[[frame.Frame, FakeConnection], None]
OnLogin = Callable[[frame.Frame, FakeConnection, int], bool]
RealDial = Callable[[], Awaitable[RingConnection]]


@dataclass
class Dials:
    count: int = 0


@dataclass
class Rig:
    ring: Ring
    pool: MemberPool
    context: PoolContext
    address: str
    warnings: list[PoolWarning] = field(default_factory=list[PoolWarning])
    dials: Dials = field(default_factory=Dials)


def dialer_for(world: Harness, ring: Ring, max_in_flight: int | None = None) -> RealDial:
    """The dial of a member: a trusted, logged-in connection, as the client makes them."""
    login = world.login_for(ring.node, PASSWORD)
    overrides: dict[str, object] = {"login": login}
    if max_in_flight is not None:
        overrides["max_in_flight"] = max_in_flight

    async def dial() -> RingConnection:
        return await RingConnection.dial(world.options(ring, **overrides))

    return dial


@contextlib.asynccontextmanager
async def rig(
    world: Harness,
    *,
    size: int = 4,
    answer: bool = False,
    on_ring: OnRing | None = None,
    on_login: OnLogin | None = None,
    random: Callable[[], float] | None = None,
    request_timeout: float | None = None,
    max_in_flight: int | None = None,
    dial: Callable[[RealDial], Awaitable[RingConnection]] | None = None,
) -> AsyncGenerator[Rig]:
    """A pool of ``size`` links over a ring server. ``dial`` replaces the dial and is handed the
    real one to call. The pool is closed on the way out, whatever the test did."""
    ring = await world.ring(answer=answer, on_ring=on_ring, on_login=on_login)
    warnings: list[PoolWarning] = []
    context = PoolContext(warn=warnings.append)
    counted = Dials()
    real = dialer_for(world, ring, max_in_flight)

    async def counting_dial() -> RingConnection:
        counted.count += 1
        return await real() if dial is None else await dial(real)

    options = MemberPoolOptions(
        address=f"127.0.0.1:{ring.server.port}",
        size=size,
        context=context,
        dial=counting_dial,
        random=random,
        request_timeout=request_timeout,
    )
    pool = MemberPool(options)
    scene = Rig(ring, pool, context, options.address, warnings, counted)
    try:
        yield scene
    finally:
        await pool.aclose()


def pending_timers() -> int:
    """How many timers the running loop still has scheduled. asyncio keeps them in a private heap
    and has no public count, so a test that proves a close left none reads it here, in one place."""
    loop: Any = asyncio.get_running_loop()
    return sum(1 for handle in loop._scheduled if not handle.cancelled())
