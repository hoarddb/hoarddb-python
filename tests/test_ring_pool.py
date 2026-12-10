# SPDX-License-Identifier: Apache-2.0
"""The pool of one member (unit 7), over a fake in-process server with a real TLS handshake and a
real login. Each test is a rule of the Go driver's pool: one pool per member address, a pool size
of 8 and lazy growth, the pick rule, a request id claimed for the whole client, a caller's deadline
that never ends a connection, the redial ladder, the server's cap held and warned once, and a
close that leaves no socket, no task and no timer. Node's ring-pool tests, one for one; a caller's
AbortSignal there is the cancelled task here."""

from __future__ import annotations

import asyncio
import contextlib
import random
import re
import time
from collections.abc import AsyncGenerator
from typing import Any

import pytest

import faketls
from aiokit import aio
from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb.ring._client import RingClient, RingClientOptions
from hoarddb.ring._connection import RingConnection, TooManyConnectionsError
from hoarddb.ring._constants import OPCODE
from hoarddb.ring._pool import (
    CAP_HOLD,
    DEFAULT_POOL_SIZE,
    REDIAL_BACKOFF_MAX_MS,
    REDIAL_BACKOFF_MIN_MS,
    IdClaims,
    LinkLoad,
    MemberPool,
    MemberPoolOptions,
    PoolContext,
    jittered_backoff_ms,
    pick_index,
    redial_backoff_ms,
)
from poolrig import Rig, dialer_for, pending_timers, rig
from ringserver import RING_REPLY, FakeConnection, Harness, harness, until

ADMIN = OPCODE["OpRingAdmin"]
PING = bytes([1, 2, 3, 4])
NOT_AUTHENTICATED = 0x0C
OVERLOADED = 0x0D


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-pool-id"), "ring")


def answer(received: frame.Frame, on: FakeConnection) -> None:
    on.reply(RING_REPLY, received.request_id, received.payload)


def later(delay: float, received: frame.Frame, on: FakeConnection) -> None:
    asyncio.get_running_loop().call_later(delay, answer, received, on)


def cap_refusal(received: frame.Frame, on: FakeConnection) -> None:
    on.reply_doc(
        opcodes.ERROR,
        received.request_id,
        {
            "code": OVERLOADED,
            "message": "connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP); "
            "retry shortly",
        },
    )


def cap_on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
    cap_refusal(received, on)
    return True


def revoked(received: frame.Frame, on: FakeConnection) -> None:
    on.reply_doc(
        opcodes.ERROR,
        received.request_id,
        {"code": NOT_AUTHENTICATED, "message": "login revoked"},
    )


def new_id() -> bytes:
    return frame.new_request_id()


async def ping(
    scene: Rig, *, timeout: float | None = None, request_id: bytes | None = None
) -> frame.Frame:
    return await scene.pool.roundtrip(ADMIN, PING, request_id or new_id(), timeout=timeout)


async def hammer(scene: Rig, workers: int, seconds: float) -> list[BaseException]:
    """Runs ``workers`` loops of pings until ``seconds`` have passed, and returns every failure."""
    stop_at = time.monotonic() + seconds
    failures: list[BaseException] = []

    async def work() -> None:
        while time.monotonic() < stop_at:
            try:
                await ping(scene, timeout=10)
            except Exception as error:
                failures.append(error)
                return

    await asyncio.gather(*(work() for _ in range(workers)))
    return failures


# ---- the numbers and the pure rules -----------------------------------------------------------


def test_the_pool_numbers_are_the_go_drivers() -> None:
    assert DEFAULT_POOL_SIZE == 8
    assert REDIAL_BACKOFF_MIN_MS == 10
    assert REDIAL_BACKOFF_MAX_MS == 1000
    assert CAP_HOLD == 30.0


def test_the_redial_ladder_starts_at_10_ms_doubles_stops_at_1_s_and_each_wait_is_cut_by_half() -> (
    None
):
    backoff = 0
    seen: list[int] = []
    for _ in range(10):
        backoff = redial_backoff_ms(backoff)
        seen.append(backoff)
    assert seen == [10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000]
    assert jittered_backoff_ms(640, lambda: 0.0) == 320, "the shortest wait is half the step"
    assert jittered_backoff_ms(640, lambda: 0.999999) == 640, "the longest is the whole step"
    for _ in range(200):
        wait = jittered_backoff_ms(160, random.random)
        assert 80 <= wait <= 160


def up(pending: int) -> LinkLoad:
    return LinkLoad(pending=pending, up=True, dial_at=0.0)


def down(dial_at: float) -> LinkLoad:
    return LinkLoad(pending=0, up=False, dial_at=dial_at)


NOW = 1000.0
PICK_ROWS: list[tuple[str, list[LinkLoad], int]] = [
    (
        "an up link with nothing waiting is the fastest, whatever its index",
        [up(3), up(0), up(1)],
        1,
    ),
    ("the lowest index wins a tie of idle links", [up(0), up(0)], 0),
    (
        "a link that may dial now beats a busy up link: the pool grows under load",
        [up(2), down(0)],
        1,
    ),
    ("a link whose redial is due exactly now may dial", [up(2), down(NOW)], 1),
    (
        "a link whose redial is in the future is passed over for the least busy up link",
        [up(5), up(2), down(NOW + 100)],
        1,
    ),
    (
        "the least busy up link, lowest index on a tie, once the pool is full",
        [up(4), up(2), up(2)],
        1,
    ),
    (
        "with no link up, the one whose redial may start first",
        [down(NOW + 500), down(NOW + 200), down(NOW + 300)],
        1,
    ),
    (
        "links are read in index order: a due redial at index 0 comes before an idle link at 1",
        [down(0), up(0)],
        0,
    ),
]


@pytest.mark.parametrize(
    ("name", "loads", "want"), PICK_ROWS, ids=[row[0][:40] for row in PICK_ROWS]
)
def test_the_pick_rule(name: str, loads: list[LinkLoad], want: int) -> None:
    assert pick_index(loads, NOW) == want, name


def test_a_request_id_is_claimed_once_at_a_time_and_released() -> None:
    claims = IdClaims()
    request_id = new_id()
    claims.claim(request_id)
    with pytest.raises(errors.InvalidArgumentError, match="already in flight") as refused:
        claims.claim(request_id)
    assert refused.value.write_outcome == "not_applied"
    claims.release(request_id)
    claims.claim(request_id)
    assert claims.size == 1


# ---- links and growth --------------------------------------------------------------------------


@aio
async def test_an_idle_client_keeps_one_connection_whatever_the_pool_size(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, rig(world, answer=True, size=8) as scene:
        for _ in range(20):
            await ping(scene)
        assert scene.ring.logins.count == 1
        assert scene.dials.count == 1
        assert len(scene.pool.links) == 8
        assert scene.pool.open_links() == 1


@aio
async def test_a_saturated_client_opens_more_than_one_connection_and_no_more_than_the_pool_holds(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: later(0.02, received, on), size=4) as scene,
    ):
        assert await hammer(scene, 16, 0.3) == []
        assert 2 <= scene.ring.logins.count <= 4, f"{scene.ring.logins.count} logins, want 2 to 4"


@aio
async def test_a_burst_made_in_one_turn_of_the_loop_is_spread_over_the_pool(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: later(0.03, received, on), size=4) as scene,
    ):
        await ping(scene)  # the first connection is up and idle
        await asyncio.gather(*(ping(scene) for _ in range(8)))
        assert scene.ring.logins.count >= 2, (
            "every request of the burst saw the same idle link, because none had been counted "
            "against it yet"
        )


@aio
async def test_a_reply_comes_back_on_the_connection_the_request_left_on(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: later(0.005, received, on), size=3) as scene,
    ):
        ids = [new_id() for _ in range(24)]
        replies = await asyncio.gather(
            *(
                scene.pool.roundtrip(ADMIN, bytes([index]), request_id)
                for index, request_id in enumerate(ids)
            )
        )
        for index, (request_id, reply) in enumerate(zip(ids, replies, strict=True)):
            assert reply.request_id == request_id
            assert reply.payload == bytes([index])


@aio
async def test_a_pool_of_size_1_serves_everything_on_its_one_connection(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: later(0.002, received, on), size=1) as scene,
    ):
        assert await hammer(scene, 8, 0.1) == []
        assert scene.ring.logins.count == 1


# ---- the request id ----------------------------------------------------------------------------


@aio
async def test_a_request_id_in_flight_is_refused_on_any_connection_and_nothing_is_sent(
    identity: faketls.Identity,
) -> None:
    held: list[tuple[frame.Frame, FakeConnection]] = []

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        held.append((received, on))
        if len(held) >= 2:
            answer(received, on)

    async with harness(identity) as world, rig(world, on_ring=on_ring, size=2) as scene:
        request_id = new_id()
        first = asyncio.ensure_future(ping(scene, request_id=request_id))
        await until(lambda: len(held) == 1, "the first request to reach the server")
        with pytest.raises(errors.InvalidArgumentError, match="already in flight") as refused:
            await ping(scene, request_id=request_id)
        assert refused.value.write_outcome == "not_applied"
        assert len(held) == 1, "the refused request was not sent"
        answer(*held[0])
        await first
        await ping(scene, request_id=request_id)  # free again once answered
        assert len(held) == 2


@aio
async def test_the_claim_is_for_the_whole_client_two_pools_sharing_a_context_refuse_the_same_id(
    identity: faketls.Identity,
) -> None:
    held: list[tuple[frame.Frame, FakeConnection]] = []
    async with harness(identity) as world:
        context = PoolContext()
        one = await world.ring(on_ring=lambda received, on: held.append((received, on)))
        two = await world.ring(answer=True)
        first_pool = MemberPool(MemberPoolOptions("one:1", 2, dialer_for(world, one), context))
        second_pool = MemberPool(MemberPoolOptions("two:2", 2, dialer_for(world, two), context))
        try:
            request_id = new_id()
            first = asyncio.ensure_future(first_pool.roundtrip(ADMIN, PING, request_id))
            await until(lambda: len(held) == 1, "the first request to reach the first member")
            with pytest.raises(errors.InvalidArgumentError, match="already in flight"):
                await second_pool.roundtrip(ADMIN, PING, request_id)
            assert two.seen == [], "nothing was sent to the second member"
            first_pool.close()
            with pytest.raises(errors.ClientClosedError):
                await first
        finally:
            await first_pool.aclose()
            await second_pool.aclose()


# ---- a caller's deadline never ends a connection -----------------------------------------------


@aio
async def test_a_callers_deadline_ends_that_callers_wait_and_keeps_the_connection(
    identity: faketls.Identity,
) -> None:
    held: list[tuple[frame.Frame, FakeConnection]] = []
    hold = True

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        if hold:
            held.append((received, on))
        else:
            answer(received, on)

    async with harness(identity) as world, rig(world, on_ring=on_ring) as scene:
        with pytest.raises(errors.RequestTimeoutError) as timed_out:
            await ping(scene, timeout=0.03)
        assert timed_out.value.write_outcome == "unknown"
        hold = False
        answer(*held[0])  # the late answer of the caller that gave up is dropped
        reply = await ping(scene)
        assert reply.opcode == RING_REPLY
        assert scene.ring.logins.count == 1, "the connection was kept"
        assert scene.dials.count == 1


@aio
async def test_a_cancelled_call_ends_that_callers_wait_and_keeps_the_connection(
    identity: faketls.Identity,
) -> None:
    hold = True

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        if not hold:
            answer(received, on)

    async with harness(identity) as world, rig(world, on_ring=on_ring) as scene:
        call = asyncio.ensure_future(ping(scene))
        await until(lambda: len(scene.ring.seen) == 1, "the request to reach the server")
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        hold = False
        await ping(scene)
        assert scene.ring.logins.count == 1


@aio
async def test_a_call_with_no_time_of_its_own_is_bounded_by_the_pools_request_timeout(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: None, request_timeout=0.04) as scene,
    ):
        started = time.monotonic()
        with pytest.raises(errors.RequestTimeoutError):
            await ping(scene)
        assert time.monotonic() - started < 1


# ---- the redial ladder -------------------------------------------------------------------------


def refused_dial(_real: Any) -> Any:
    async def refuse() -> RingConnection:
        raise errors.ConnectionFailedError("refused", operation="connect")

    return refuse()


@aio
async def test_a_dial_that_fails_leaves_the_request_unsent_and_starts_the_ladder_at_10_ms(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, answer=True, random=lambda: 1.0, dial=refused_dial) as scene,
    ):
        with pytest.raises(errors.HoardDBError):
            await ping(scene, timeout=2)
        state = scene.pool.links[0].snapshot()
        assert not state.up
        assert state.backoff_ms >= 10
        assert isinstance(state.last_dial_error, errors.ConnectionFailedError)


@aio
async def test_a_failed_dial_reaches_the_caller_as_a_request_that_was_never_sent(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(world, answer=True, size=1, dial=refused_dial) as scene,
    ):
        with pytest.raises(errors.HoardDBError) as failed:
            await ping(scene, timeout=0.04)
        assert failed.value.write_outcome == "not_applied"


@aio
async def test_a_connection_that_ended_unanswered_backs_off_and_an_answered_one_redials_at_once(
    identity: faketls.Identity,
) -> None:
    mode = "drop"

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        if mode == "drop":
            on.destroy()
        elif mode == "answer-then-drop":
            answer(received, on)
            asyncio.get_running_loop().call_later(0.005, on.destroy)
        else:
            answer(received, on)

    async with (
        harness(identity) as world,
        rig(world, size=1, random=lambda: 1.0, on_ring=on_ring) as scene,
    ):
        link = scene.pool.links[0]
        # The login was accepted and the connection ended with no reply, so the login proves
        # nothing.
        with pytest.raises(errors.ConnectionFailedError) as dropped:
            await ping(scene, timeout=2)
        assert dropped.value.write_outcome != "not_applied"
        await until(lambda: not link.snapshot().up, "the link to notice its connection ended")
        unanswered = link.snapshot()
        assert not unanswered.proven
        assert unanswered.backoff_ms == 10
        assert unanswered.dial_at > time.monotonic() - 0.005, "the next redial waits"
        # The wait is served, the next connection answers once and then ends: that one was proven.
        mode = "answer-then-drop"
        await ping(scene, timeout=2)
        await until(lambda: not link.snapshot().up, "the answered connection to end")
        answered = link.snapshot()
        assert answered.backoff_ms == 0, "a connection the server answered on forgets the ladder"
        assert answered.dial_at == 0, "and the next call dials at once"
        mode = "serve"
        before = scene.dials.count
        await ping(scene)
        assert scene.dials.count == before + 1


@aio
async def test_a_dial_cut_off_by_the_callers_own_deadline_starts_no_backoff(
    identity: faketls.Identity,
) -> None:
    async def never(_real: Any) -> RingConnection:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async with harness(identity) as world, rig(world, size=1, dial=never) as scene:
        with pytest.raises(errors.RequestTimeoutError):
            await ping(scene, timeout=0.03)
        state = scene.pool.links[0].snapshot()
        assert state.backoff_ms == 0
        assert state.dial_at == 0
        assert state.last_dial_error is None


@aio
async def test_a_failed_growth_dial_falls_back_to_an_open_connection(
    identity: faketls.Identity,
) -> None:
    def on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
        if number == 1:
            return False
        on.destroy()
        return True

    async with (
        harness(identity) as world,
        rig(
            world,
            size=4,
            on_ring=lambda received, on: later(0.01, received, on),
            on_login=on_login,
        ) as scene,
    ):
        started = time.monotonic()
        assert await hammer(scene, 8, 0.3) == []
        assert scene.ring.logins.count >= 2, "the load never tried to grow the pool"
        assert time.monotonic() - started < 3


# ---- the server's cap --------------------------------------------------------------------------


@aio
async def test_a_pool_at_the_servers_limit_keeps_serving_holds_the_refused_slots_and_warns_once(
    identity: faketls.Identity,
) -> None:
    def on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
        if number <= 2:
            return False
        cap_refusal(received, on)
        return True

    async with (
        harness(identity) as world,
        rig(
            world,
            size=8,
            on_ring=lambda received, on: later(0.005, received, on),
            on_login=on_login,
        ) as scene,
    ):
        assert await hammer(scene, 32, 0.3) == [], (
            "a call against a full server goes out on a live link"
        )
        assert scene.ring.logins.count <= 8, (
            f"{scene.ring.logins.count} logins in 300 ms, want at most 8: a refused slot is "
            "held, not retried on the ladder"
        )
        assert len(scene.warnings) == 1, "one record for the client, however many slots refused"
        warning = scene.warnings[0]
        assert warning.address == scene.address
        assert warning.pool_size == 8
        assert 1 <= warning.open <= 2
        assert re.search("pool_size", warning.fix)
        assert re.search("HOARDDB_TCP_MAX_CONNS_PER_IP", warning.fix)
        held = [
            link
            for link in scene.pool.links
            if link.snapshot().dial_at > time.monotonic() + CAP_HOLD - 5
        ]
        assert len(held) >= 1, "a refused slot is held for the cap hold"


@aio
async def test_a_call_on_a_full_server_fails_at_once_when_its_deadline_is_shorter_than_the_hold(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, rig(world, size=2, on_login=cap_on_login) as scene:
        with pytest.raises(TooManyConnectionsError):
            await ping(scene, timeout=2)
        with pytest.raises(TooManyConnectionsError):
            await ping(scene, timeout=2)
        started = time.monotonic()
        with pytest.raises(TooManyConnectionsError) as capped:
            await ping(scene, timeout=0.3)
        assert capped.value.write_outcome == "not_applied"
        assert time.monotonic() - started < 0.15, "the caller is told why and does not wait"


# ---- NOT_AUTHENTICATED -------------------------------------------------------------------------


@aio
async def test_a_connection_whose_login_was_revoked_is_replaced_and_the_request_goes_again_once(
    identity: faketls.Identity,
) -> None:
    ids: list[bytes] = []

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        ids.append(received.request_id)
        if len(ids) == 1:
            revoked(received, on)
            return
        answer(received, on)

    async with harness(identity) as world, rig(world, size=1, on_ring=on_ring) as scene:
        request_id = new_id()
        reply = await ping(scene, request_id=request_id)
        assert reply.opcode == RING_REPLY
        assert ids == [request_id, request_id]
        assert scene.ring.logins.count == 2


@aio
async def test_a_second_not_authenticated_is_returned_as_it_came(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, rig(world, size=1, on_ring=revoked) as scene:
        reply = await ping(scene)
        assert reply.opcode == opcodes.ERROR
        assert len(scene.ring.seen) == 2


# ---- close -------------------------------------------------------------------------------------


@aio
async def test_close_ends_every_call_closes_every_socket_and_a_later_call_never_dials(
    identity: faketls.Identity,
) -> None:
    held: list[FakeConnection] = []
    async with (
        harness(identity) as world,
        rig(world, on_ring=lambda received, on: held.append(on), size=3) as scene,
    ):
        calls = [asyncio.ensure_future(ping(scene, timeout=20)) for _ in range(6)]
        await until(lambda: len(scene.ring.seen) == 6, "the six requests to reach the server")
        scene.pool.close()
        outcomes = await asyncio.gather(*calls, return_exceptions=True)
        for outcome in outcomes:
            assert isinstance(outcome, errors.ClientClosedError), repr(outcome)
        await until(
            lambda: all(connection.closed for connection in scene.ring.server.connections),
            "every socket to close",
        )
        dials = scene.dials.count
        with pytest.raises(errors.ClientClosedError):
            await ping(scene)
        assert scene.dials.count == dials
        scene.pool.close()  # twice is safe


@aio
async def test_close_during_a_dial_ends_the_dial_and_the_call_waiting_on_it(
    identity: faketls.Identity,
) -> None:
    cancelled = False

    async def hanging(_real: Any) -> RingConnection:
        nonlocal cancelled
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise
        raise AssertionError("unreachable")

    async with harness(identity) as world, rig(world, size=1, dial=hanging) as scene:
        call = asyncio.ensure_future(ping(scene, timeout=20))
        await until(lambda: scene.dials.count == 1, "the dial to start")
        scene.pool.close()
        with pytest.raises(errors.ClientClosedError):
            await call
        await scene.pool.aclose()
        assert cancelled


@aio
async def test_close_leaves_no_timer_and_no_task_not_even_a_caller_waiting_out_a_held_slot(
    identity: faketls.Identity,
) -> None:
    baseline = pending_timers()
    async with harness(identity) as world, rig(world, size=1, on_login=cap_on_login) as scene:
        with pytest.raises(TooManyConnectionsError):
            await ping(scene, timeout=2)  # the slot is now held for 30 s
        waiting = asyncio.ensure_future(ping(scene, timeout=60))
        await asyncio.sleep(0.02)
        await scene.pool.aclose()
        assert isinstance(
            (await asyncio.gather(waiting, return_exceptions=True))[0], errors.ClientClosedError
        )
        await asyncio.sleep(0)
        assert pending_timers() <= baseline, f"{pending_timers() - baseline} timers outlive close"


# ---- the client holds the pools ----------------------------------------------------------------


@contextlib.asynccontextmanager
async def client_over(world: Harness, **settings: Any) -> AsyncGenerator[tuple[RingClient, Rig]]:
    async with rig(world, answer=True) as scene:
        options = RingClientOptions(connection=world.options(scene.ring), **settings)
        client = await RingClient.connect(options)
        try:
            yield client, scene
        finally:
            await client.aclose()


@aio
async def test_pool_size_defaults_to_8_takes_a_number_from_1_up_and_refuses_anything_else(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        async with client_over(world) as (client, _):
            assert len(client.home_pool.links) == 8
        async with client_over(world, pool_size=3) as (client, _):
            assert len(client.home_pool.links) == 3
        async with client_over(world, pool_size=0) as (client, _):
            assert len(client.home_pool.links) == 8
        for bad in (-1, 1.5, float("nan")):
            with pytest.raises(errors.ConfigError, match=r"pool_size.*default of 8"):
                async with client_over(world, pool_size=bad):
                    pass


@aio
async def test_the_connection_connect_opened_is_the_first_link_of_the_home_pool(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, client_over(world, pool_size=4) as (client, scene):
        assert scene.ring.logins.count == 1, "connect() made one login and no more"
        assert client.home_pool.open_links() == 1
        assert client.home_pool.address == f"127.0.0.1:{scene.ring.server.port}"


@aio
async def test_a_pool_is_kept_per_address_in_its_canonical_spelling(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, client_over(world) as (client, scene):
        port = scene.ring.server.port
        home = client.pool_for(f"127.0.0.1:{port}")
        assert home is client.home_pool
        assert client.pool_for(f"127.0.0.1:{port}") is home
        assert client.pool_for(f"127.0.0.1:0{port}") is home, "a leading zero is the same port"
        other = client.pool_for("127.0.0.1:1")
        assert other is not home
        assert other.address == "127.0.0.1:1"
        assert client.pool_for("[::1]:7434") is client.pool_for("[0:0:0:0:0:0:0:1]:7434")
        assert client.pool_for("Node-A.example:7434") is client.pool_for("node-a.example:7434")
        assert client.pool_for("localhost:7434") is not client.pool_for("127.0.0.1:7434")


@aio
async def test_client_close_closes_every_pool_the_home_pool_and_the_ones_for_other_members(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, client_over(world) as (client, scene):
        other = client.pool_for("127.0.0.1:1")
        client.close()
        with pytest.raises(errors.ClientClosedError):
            await client.home_pool.roundtrip(ADMIN, PING, new_id())
        with pytest.raises(errors.ClientClosedError):
            await other.roundtrip(ADMIN, PING, new_id())
        await until(
            lambda: all(connection.closed for connection in scene.ring.server.connections),
            "the sockets to close",
        )


@aio
async def test_aclose_returns_only_when_every_socket_of_the_pool_is_released(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, rig(world, size=3, answer=True) as scene:
        await asyncio.gather(*(ping(scene, timeout=5) for _ in range(6)))
        connections = [link.connection for link in scene.pool.links if link.connection is not None]
        assert connections, "the pool holds at least one connection"
        await scene.pool.aclose()
        assert all(connection.lost for connection in connections), (
            "a socket outlives aclose: a program that exits right after it would leak it"
        )
