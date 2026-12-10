# SPDX-License-Identifier: Apache-2.0
"""The one rule for a failed send (unit 8): what a failed dial or a failed send means for the
link's backoff, the member's status and the call. The Go driver's table is the reference and this
file is that table, row for row: nothing else in the package reads a dial or a write error to
decide a retry, a backoff or a status. Statuses are the client's own view and say nothing of what
the cluster thinks. Node's ring-failure tests, one for one."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import pytest

import faketls
from aiokit import aio
from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb.ring._connection import RingConnection, TooManyConnectionsError
from hoarddb.ring._constants import OPCODE
from hoarddb.ring._failure import DialFailure, MemberStatus, classify_dial, dial_rule
from hoarddb.ring._login import (
    LaggingNodeError,
    LoginEndedError,
    LoginHoldingOffError,
    LoginRefusedError,
    PasswordChangedError,
    ServerProofError,
)
from hoarddb.ring._pool import CAP_HOLD
from poolrig import RealDial, Rig, rig
from ringserver import RING_REPLY, FakeConnection, harness, until

ADMIN = OPCODE["OpRingAdmin"]
PING = bytes([1, 2, 3, 4])


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-failure-id"), "ring")


def answer(received: frame.Frame, on: FakeConnection) -> None:
    on.reply(RING_REPLY, received.request_id, received.payload)


def cap_on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
    on.reply_doc(
        opcodes.ERROR,
        received.request_id,
        {
            "code": 0x0D,
            "message": "connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP); "
            "retry shortly",
        },
    )
    return True


async def ping(scene: Rig, timeout: float | None = None) -> frame.Frame:
    return await scene.pool.roundtrip(ADMIN, PING, frame.new_request_id(), timeout=timeout)


def refused(code: int) -> LoginRefusedError:
    return LoginRefusedError("a:1", "ada", code, "no")


def trust(code: str) -> errors.TlsTrustError:
    return errors.TlsTrustError("not pinned", code=code, operation="connect")


def status_of(scene: Rig) -> str:
    """The member's status as a plain word: a comparison after a call is not narrowed."""
    return scene.pool.status


async def settle() -> None:
    await asyncio.sleep(0.015)


def failing_dial(error: Exception) -> Callable[[RealDial], Awaitable[RingConnection]]:
    async def dial(_real: RealDial) -> RingConnection:
        raise error

    return dial


# ---- the pure rule -----------------------------------------------------------------------------

REFUSED_DIAL = errors.ConnectionFailedError("Cannot connect to a:1", operation="connect")
CLASSIFY_ROWS: list[tuple[str, Exception, bool, DialFailure]] = [
    ("the caller's deadline cut the dial off", TimeoutError(), True, "caller_gave_up"),
    ("a refused connection, with the caller still waiting", REFUSED_DIAL, False, "failed"),
    (
        "the dial's own timeout, with the caller still waiting",
        errors.ConnectionFailedError("the login did not finish in 5000 ms", operation="connect"),
        False,
        "failed",
    ),
    (
        "a refusal that is not a failure of this one: the caller gave up in the same instant",
        REFUSED_DIAL,
        True,
        "caller_gave_up",
    ),
    (
        "the server's per-address limit",
        TooManyConnectionsError("connection limit reached"),
        False,
        "capped",
    ),
    (
        "the cap is believed even when the caller also gave up",
        TooManyConnectionsError("connection limit reached"),
        True,
        "capped",
    ),
    ("a key that is not pinned", trust("TLS_FINGERPRINT_MISMATCH"), False, "untrusted"),
    ("a server the known-servers file does not hold", trust("TLS_UNTRUSTED"), False, "untrusted"),
    ("a server whose recorded key changed", trust("TLS_KEY_CHANGED"), False, "untrusted"),
    ("a login refused for CREDENTIALS ends the login", refused(1), False, "rejected"),
    ("a login refused for EXCHANGE", refused(9), False, "rejected"),
    ("a login refused for PROTOCOL_MISMATCH", refused(5), False, "rejected"),
    ("a rejected login is final even when the caller also gave up", refused(1), True, "rejected"),
    ("a login the driver ended earlier", LoginEndedError(refused(1), "ada"), False, "rejected"),
    ("the password changed", PasswordChangedError("ada"), False, "rejected"),
    (
        "a server that could not prove it holds the credential",
        ServerProofError("a:1", "ada", "no proof"),
        False,
        "rejected",
    ),
    (
        "RATE_LIMITED is the server's answer to this host, not a verdict on the login",
        refused(6),
        False,
        "failed",
    ),
    ("INTERNAL is not a credential failure either", refused(8), False, "failed"),
    (
        "the hold after RATE_LIMITED says nothing about the member",
        LoginHoldingOffError(1.0, refused(6)),
        False,
        "login_waits",
    ),
    (
        "a node with another salt inside the grace says nothing about the member",
        LaggingNodeError("a:1", "ada"),
        False,
        "login_waits",
    ),
]


@pytest.mark.parametrize(
    ("name", "error", "gave_up", "want"), CLASSIFY_ROWS, ids=[row[0][:44] for row in CLASSIFY_ROWS]
)
def test_classify_dial_says_what_a_failed_dial_means_by_class_and_never_by_text(
    name: str, error: Exception, gave_up: bool, want: DialFailure
) -> None:
    assert classify_dial(error, gave_up) == want, name


RULE_ROWS: list[tuple[DialFailure, str, str, bool]] = [
    ("failed", "advances", "dead", False),
    ("caller_gave_up", "none", "unchanged", False),
    ("rejected", "none", "unchanged", True),
    ("capped", "held", "capped", False),
    ("untrusted", "held", "untrusted", False),
    ("login_waits", "advances", "unchanged", False),
]


@pytest.mark.parametrize(("kind", "ladder", "status", "final"), RULE_ROWS)
def test_dial_rule_is_what_each_kind_does_to_the_ladder_and_the_status(
    kind: DialFailure, ladder: str, status: str, final: bool
) -> None:
    rule = dial_rule(kind)
    assert (rule.ladder, rule.status, rule.final) == (ladder, status, final), kind


# ---- the status of a member --------------------------------------------------------------------


@aio
async def test_a_member_whose_dial_fails_with_no_link_up_is_dead_and_reachable_again_on_success(
    identity: faketls.Identity,
) -> None:
    fail = True

    async def dial(real: RealDial) -> RingConnection:
        if fail:
            raise errors.ConnectionFailedError("refused", operation="connect")
        return await real()

    async with (
        harness(identity) as world,
        rig(world, answer=True, size=2, random=lambda: 0.0, dial=dial) as scene,
    ):
        assert status_of(scene) == "reachable"
        with pytest.raises(errors.HoardDBError):
            await ping(scene, 0.5)
        assert status_of(scene) == "dead"
        fail = False
        await settle()
        await ping(scene, 2)
        assert status_of(scene) == "reachable"


@aio
async def test_a_member_at_its_cap_is_capped_not_dead_and_its_slot_is_held(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, rig(world, size=1, on_login=cap_on_login) as scene:
        with pytest.raises(TooManyConnectionsError):
            await ping(scene, 1)
        assert status_of(scene) == "capped"
        state = scene.pool.links[0].snapshot()
        assert state.dial_at > time.monotonic() + CAP_HOLD - 5, "held for the cap hold"
        assert state.backoff_ms == 0, "the ladder is for a server that cannot be reached"


@aio
async def test_a_member_that_fails_the_trust_check_is_untrusted_until_a_dial_succeeds(
    identity: faketls.Identity,
) -> None:
    untrusted = True

    async def dial(real: RealDial) -> RingConnection:
        if untrusted:
            raise trust("TLS_FINGERPRINT_MISMATCH")
        return await real()

    async with harness(identity) as world, rig(world, answer=True, size=2, dial=dial) as scene:
        with pytest.raises(errors.TlsTrustError):
            await ping(scene, 1)
        assert status_of(scene) == "untrusted"
        held = scene.pool.links[0].snapshot()
        assert held.dial_at > time.monotonic() + CAP_HOLD - 5, "the slot is held"
        assert held.backoff_ms == 0, "the ladder is left alone"
        untrusted = False  # the options changed; the status says so only when a dial succeeds
        assert status_of(scene) == "untrusted"
        await ping(scene, 2)  # the other slot is free to dial, and it succeeds
        assert status_of(scene) == "reachable"


@aio
async def test_a_failed_growth_dial_does_not_mark_the_member(identity: faketls.Identity) -> None:
    def on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
        if number == 1:
            return False
        on.destroy()
        return True

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        asyncio.get_running_loop().call_later(0.02, answer, received, on)

    async with (
        harness(identity) as world,
        rig(world, size=2, on_ring=on_ring, on_login=on_login) as scene,
    ):
        await ping(scene, 5)  # the first connection is up; the load that follows asks for more
        await asyncio.gather(*(ping(scene, 5) for _ in range(6)))
        assert status_of(scene) == "reachable"
        assert scene.ring.logins.count >= 2, "the load did try to grow the pool"


@aio
async def test_a_login_the_server_rejected_is_final_for_the_whole_client(
    identity: faketls.Identity,
) -> None:
    rejected = False

    async def dial(real: RealDial) -> RingConnection:
        if rejected:
            raise LoginEndedError(refused(1), "ada")
        return await real()

    async with harness(identity) as world, rig(world, answer=True, size=2, dial=dial) as scene:
        await ping(scene)  # the first connection logs in
        rejected = True
        first = scene.pool.links[0]
        scene.ring.server.connections[0].destroy()
        await until(lambda: not first.up, "the connection to end")
        with pytest.raises(LoginEndedError):
            await ping(scene, 1)
        dials = scene.dials.count
        rejected = False  # a server that would now accept is not asked: the same keys fail again
        with pytest.raises(LoginEndedError):
            await ping(scene, 1)
        assert scene.dials.count == dials
        assert isinstance(scene.context.rejected, LoginEndedError)


@aio
async def test_a_login_that_waits_advances_the_ladder_and_leaves_the_status_alone(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        rig(
            world,
            answer=True,
            size=1,
            dial=failing_dial(LaggingNodeError("a:1", "ada")),
            random=lambda: 0.0,
        ) as scene,
    ):
        with pytest.raises(LaggingNodeError):
            await ping(scene, 0.5)
        assert status_of(scene) == "reachable"
        assert scene.pool.links[0].snapshot().backoff_ms == 10


# ---- the table of a failed send ----------------------------------------------------------------


@dataclass
class Observed:
    # What happened to the link's ladder.
    backoff: str
    status: MemberStatus
    # Whether the link still has the connection the call used.
    connection: str
    # The write_outcome word on the error the call got, or None.
    outcome: str | None


@dataclass
class Row:
    name: str
    run: Callable[[Rig], Awaitable[Any]]
    want: Observed
    settings: dict[str, Any] = field(default_factory=dict[str, Any])


async def full_connection(scene: Rig) -> Any:
    held = asyncio.ensure_future(ping(scene, 20))  # takes the connection's one place
    try:
        await until(lambda: len(scene.ring.seen) == 1, "the first request to be written")
        return await ping(scene, 0.04)
    finally:
        held.cancel()
        await asyncio.gather(held, return_exceptions=True)


async def over_the_size_limit(scene: Rig) -> Any:
    await ping(scene)  # connection up
    return await scene.pool.roundtrip(ADMIN, bytes(33_554_432), frame.new_request_id(), timeout=2)


async def answered_then_dropped(scene: Rig) -> Any:
    await ping(scene)  # answered: the connection is proven
    return await scene.pool.roundtrip(ADMIN, bytes([9, 9]), frame.new_request_id(), timeout=2)


def answer_one_then_drop(received: frame.Frame, on: FakeConnection) -> None:
    if len(received.payload) == 4 and received.payload[0] == 1:
        answer(received, on)
        return
    on.destroy()


def silent(received: frame.Frame, on: FakeConnection) -> None:
    return None


def zero() -> float:
    return 0.0


def drop(received: frame.Frame, on: FakeConnection) -> None:
    on.destroy()


def no_such_thing(received: frame.Frame, on: FakeConnection) -> None:
    on.reply_doc(opcodes.ERROR, received.request_id, {"code": 3, "message": "no such thing"})


async def never(_real: RealDial) -> RingConnection:
    await asyncio.Event().wait()
    raise AssertionError("unreachable")


ROWS = [
    Row(
        "the caller's deadline came while the request waited for its turn on a full connection: "
        "nothing written, connection kept, no backoff",
        full_connection,
        Observed("none", "reachable", "kept", "not_applied"),
        {
            "on_ring": silent,
            "size": 1,
            "random": zero,
            "max_in_flight": 1,
        },
    ),
    Row(
        "no answer before the caller's deadline: every byte went, connection kept, no backoff, "
        "outcome unknown",
        lambda scene: ping(scene, 0.04),
        Observed("none", "reachable", "kept", "unknown"),
        {"on_ring": silent, "size": 1, "random": zero},
    ),
    Row(
        "the frame is over the size limit: nothing written, connection kept, no backoff",
        over_the_size_limit,
        Observed("none", "reachable", "kept", "not_applied"),
        {"answer": True, "size": 1},
    ),
    Row(
        "the connection ended before the server ever answered on it: the ladder advances, the "
        "member is not given up for one redial",
        lambda scene: ping(scene, 2),
        Observed("advanced", "reachable", "ended", "unknown"),
        {"size": 1, "random": zero, "on_ring": drop},
    ),
    Row(
        "the connection ended after the server had answered on it: ended, and no wait before the "
        "next dial",
        answered_then_dropped,
        Observed("none", "reachable", "ended", "unknown"),
        {"size": 1, "random": zero, "on_ring": answer_one_then_drop},
    ),
    Row(
        "the server answered with a refusal: connection kept and proven, the ladder reset, the "
        "member reachable",
        lambda scene: ping(scene, 2),
        Observed("none", "reachable", "kept", None),
        {"size": 1, "on_ring": no_such_thing},
    ),
    Row(
        "a dial failed: the ladder advances, and with no link up the member is dead",
        lambda scene: ping(scene, 0.5),
        Observed("advanced", "dead", "ended", "not_applied"),
        {
            "size": 1,
            "random": zero,
            "dial": failing_dial(errors.ConnectionFailedError("refused", operation="connect")),
        },
    ),
    Row(
        "a dial was cut off by the caller's own deadline: nothing about the member, no backoff",
        lambda scene: ping(scene, 0.03),
        Observed("none", "reachable", "ended", "not_applied"),
        {"size": 1, "dial": never},
    ),
    Row(
        "a dial was refused for the server's cap: the slot is held, the member is capped, not dead",
        lambda scene: ping(scene, 1),
        Observed("held", "capped", "ended", "not_applied"),
        {"size": 1, "on_login": cap_on_login},
    ),
    Row(
        "a dial failed the trust check: the slot is held and the member is untrusted",
        lambda scene: ping(scene, 1),
        Observed("held", "untrusted", "ended", "not_applied"),
        {"size": 1, "dial": failing_dial(trust("TLS_FINGERPRINT_MISMATCH"))},
    ),
]


@pytest.mark.parametrize("row", ROWS, ids=[row.name[:60] for row in ROWS])
@aio
async def test_the_failed_send_table(row: Row, identity: faketls.Identity) -> None:
    async with harness(identity) as world, rig(world, **row.settings) as scene:
        try:
            await row.run(scene)
        except errors.HoardDBError as failure:
            outcome = failure.write_outcome
        else:
            outcome = None
        await settle()
        state = scene.pool.links[0].snapshot()
        if state.dial_at > time.monotonic() + 1:
            backoff = "held"
        else:
            backoff = "advanced" if state.backoff_ms > 0 else "none"
        got = Observed(backoff, scene.pool.status, "kept" if state.up else "ended", outcome)
        assert got == row.want, row.name
