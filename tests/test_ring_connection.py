# SPDX-License-Identifier: Apache-2.0
"""The ring connection against an in-process server with a real TLS 1.3 handshake and the real
login exchange (the derivation is a fast stand-in; Argon2id is proven in test_ring_argon2.py).
What is proven here and nowhere else can break quietly: the key is judged before the first byte
is written, a reply is matched to the request id it answers whatever the order, a socket that is
not taking bytes stops admitting requests, the server's cap refusal says how to fix it, and a
caller's deadline is the caller's own and never ends the connection. A real server is the live
tests' (unit 14). Node's ring-connection tests are ported one for one; a caller's AbortSignal
there is the cancelled task here.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import cast

import pytest

import faketls
from aiokit import aio
from fakescram import PASSWORD, FakeScramNode, salt_of
from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb.options import TlsOptions
from hoarddb.ring._connection import (
    DEFAULT_MAX_IN_FLIGHT,
    DEFAULT_WRITE_STALL_SECONDS,
    TOO_MANY_CONNECTIONS_FIX,
    RingConnection,
    TooManyConnectionsError,
)
from hoarddb.ring._login import LoginRefusedError
from ringserver import (
    RING_REPLY,
    USER,
    FakeConnection,
    Ring,
    harness,
    until,
)

KEYED = 220
MEBIBYTE = bytes(1024 * 1024)


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-id"), "ring")


def arrived(ring: Ring, count: int) -> Callable[[], bool]:
    return lambda: len(ring.seen) > count


def request_id(last: int) -> bytes:
    return bytes([0x70]) * 15 + bytes([last])


async def failure_of(awaitable: Awaitable[object]) -> BaseException:
    try:
        await awaitable
    except BaseException as error:
        return error
    raise AssertionError("the call did not fail")


# ---- dial: trust, then the login ---------------------------------------------------------------


@aio
async def test_a_dial_judges_the_key_logs_in_and_reports_the_minimum_password_length(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        assert connection.closed is False
        assert connection.address == f"127.0.0.1:{ring.server.port}"
        assert connection.fingerprint == identity.fingerprint
        assert connection.password_min_length == 12
        assert (ring.node.opened, ring.node.proofs) == (1, 1)


@aio
async def test_the_defaults_are_256_in_flight_and_a_one_second_write_stall() -> None:
    assert DEFAULT_MAX_IN_FLIGHT == 256
    assert DEFAULT_WRITE_STALL_SECONDS == 1.0


@aio
async def test_a_key_that_is_not_the_pinned_one_is_refused_before_a_byte_is_written(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        wrong = "SHA256:" + "ab" * 32
        error = await failure_of(RingConnection.dial(world.options(ring, pin=wrong)))
        assert isinstance(error, errors.TlsTrustError)
        assert error.code == "TLS_FINGERPRINT_MISMATCH"
        assert ring.server.total_bytes_received() == 0, "an untrusted server was sent nothing"
        assert ring.node.opened == 0


@aio
async def test_the_known_servers_file_decides(identity: faketls.Identity, tmp_path: Path) -> None:
    directory = tmp_path / "trust"
    directory.mkdir(mode=0o700)
    async with harness(identity) as world:
        ring = await world.ring()
        address = f"127.0.0.1:{ring.server.port}"

        def tls_with(lines: str, name: str) -> TlsOptions:
            path = directory / name
            path.write_text(lines)
            path.chmod(0o600)
            return TlsOptions(known_servers_path=path)

        recorded = tls_with(f"{address} {identity.public_key.hex()}\n", "recorded")
        connection = await world.dial(ring, tls=recorded, pin=None)
        assert connection.closed is False
        assert ring.node.opened == 1

        unknown = await failure_of(
            RingConnection.dial(world.options(ring, tls=tls_with("", "empty"), pin=None))
        )
        assert isinstance(unknown, errors.TlsTrustError)
        assert unknown.code == "TLS_UNTRUSTED"
        changed = await failure_of(
            RingConnection.dial(
                world.options(ring, tls=tls_with(f"{address} {'cd' * 32}\n", "changed"), pin=None)
            )
        )
        assert isinstance(changed, errors.TlsTrustError)
        assert changed.code == "TLS_KEY_CHANGED"
        assert ring.node.opened == 1, "only the trusted dial sent a login"


@aio
async def test_a_server_with_no_alpn_is_refused_and_nothing_is_sent(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(alpn=False)
        error = await failure_of(RingConnection.dial(world.options(ring)))
        assert isinstance(error, errors.UnsupportedVersionError), str(error)
        assert "hoarddb/1" in str(error)
        assert ring.node.opened == 0
        assert ring.server.total_bytes_received() == 0


@aio
async def test_a_login_the_server_refuses_fails_the_dial_with_the_refusal_and_closes_the_socket(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(node=FakeScramNode(USER, "not the password", salt_of(1)))
        options = world.options(ring, login=world.login_for(ring.node, PASSWORD))
        error = await failure_of(RingConnection.dial(options))
        assert isinstance(error, LoginRefusedError)
        assert error.reason == "CREDENTIALS"
        await until(lambda: ring.server.connections[0].closed, "the server to see the socket close")


@aio
async def test_a_server_that_never_answers_the_login_fails_the_dial_at_its_own_time_limit(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(on_frame=lambda received, connection: None)
        started = asyncio.get_running_loop().time()
        error = await failure_of(RingConnection.dial(world.options(ring, dial_timeout=0.15)))
        assert isinstance(error, errors.ConnectionFailedError)
        assert "150 ms" in str(error)
        assert asyncio.get_running_loop().time() - started < 2


CAP_REFUSAL = {
    "code": 13,
    "message": (
        "connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP); retry shortly"
    ),
}


@aio
async def test_the_servers_cap_refusal_is_a_too_many_connections_error_that_names_the_fix(
    identity: faketls.Identity,
) -> None:
    def speaks_first(connection: FakeConnection) -> None:
        connection.reply_doc(opcodes.ERROR, bytes(16), CAP_REFUSAL)
        connection.end()

    def answers_login(received: frame.Frame, connection: FakeConnection) -> None:
        connection.reply_doc(opcodes.ERROR, received.request_id, CAP_REFUSAL)

    async with harness(identity) as world:
        first = await world.ring(
            on_frame=lambda received, connection: None, on_connect=speaks_first
        )
        second = await world.ring(on_frame=answers_login)
        for ring in (first, second):
            error = await failure_of(RingConnection.dial(world.options(ring)))
            assert isinstance(error, TooManyConnectionsError)
            assert isinstance(error, errors.OverloadedError)
            text = str(error)
            assert "refused this connection (too many connections from this host)" in text
            assert (
                "connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP)." in text
            ), "the server's words, without 'retry shortly'"
            assert "retry shortly" not in text
            assert TOO_MANY_CONNECTIONS_FIX in text
            assert "lower pool_size" in TOO_MANY_CONNECTIONS_FIX
            assert "8 connections to each member" in TOO_MANY_CONNECTIONS_FIX
            assert "HOARDDB_TCP_MAX_CONNS_PER_IP" in TOO_MANY_CONNECTIONS_FIX
            assert error.retryable is True
            assert error.wire_code == 13


@aio
async def test_a_server_that_closes_the_socket_without_a_word_during_the_login_may_be_at_its_limit(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(on_frame=lambda received, connection: connection.destroy())
        error = await failure_of(RingConnection.dial(world.options(ring)))
        assert isinstance(error, errors.ConnectionFailedError)
        assert "refusing connections from this host past its limit" in str(error)
        assert "HOARDDB_TCP_MAX_CONNS_PER_IP" in str(error)


# ---- requests in flight, matched by request id -------------------------------------------------


@aio
async def test_replies_are_matched_by_request_id_and_may_come_in_any_order(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        ids = [request_id(1), request_id(2), request_id(3)]
        answers = [
            asyncio.ensure_future(connection.request(KEYED, bytes([index]), request_id=rid))
            for index, rid in enumerate(ids)
        ]
        await until(lambda: len(ring.seen) == 3, "the three requests to arrive")
        assert connection.in_flight == 3
        for index in (2, 0, 1):
            received, on = ring.seen[index]
            on.reply(RING_REPLY, received.request_id, bytes([0xA0 + index]))
        frames = await asyncio.gather(*answers)
        for index, answered in enumerate(frames):
            assert answered.opcode == RING_REPLY
            assert answered.request_id == ids[index]
            assert answered.payload == bytes([0xA0 + index]), f"the reply of request {index}"
        assert connection.in_flight == 0


@aio
async def test_a_request_without_an_id_gets_a_fresh_one_and_the_id_it_was_sent_with_is_on_the_wire(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(answer=True)
        connection = await world.dial(ring)
        await connection.request(KEYED, bytes([1, 2, 3, 4]))
        await connection.request(KEYED, bytes([1, 2, 3, 4]))
        assert ring.seen[0][0].request_id != ring.seen[1][0].request_id
        mine = frame.new_request_id()
        answered = await connection.request(KEYED, bytes([9, 9, 9, 9]), request_id=mine)
        assert answered.request_id == mine
        assert ring.seen[2][0].request_id == mine


@aio
async def test_a_reply_for_an_id_nobody_is_waiting_for_is_dropped_and_the_connection_goes_on(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        answer = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the request to arrive")
        received, on = ring.seen[0]
        on.reply(RING_REPLY, request_id(99), b"\xee")
        on.reply(RING_REPLY, received.request_id, b"\x11")
        assert (await answer).payload == b"\x11"
        assert connection.closed is False


@aio
async def test_a_zero_id_an_id_in_flight_and_a_payload_over_the_frame_limit_are_refused_unsent(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        zero = await failure_of(connection.request(KEYED, b"\x01", request_id=bytes(16)))
        assert isinstance(zero, errors.InvalidArgumentError)
        assert "zero" in str(zero)
        assert zero.write_outcome == "not_applied"
        first = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(5)))
        await asyncio.sleep(0)
        again = await failure_of(connection.request(KEYED, b"\x02", request_id=request_id(5)))
        assert isinstance(again, errors.InvalidArgumentError)
        assert "already in flight" in str(again)
        huge = await failure_of(connection.request(KEYED, bytes(frame.MAX_LENGTH)))
        assert isinstance(huge, errors.FrameTooLargeError)
        assert isinstance(huge, errors.InvalidArgumentError)
        assert "Send it as several smaller requests" in str(huge)
        await until(lambda: len(ring.seen) == 1, "the first request to arrive")
        await asyncio.sleep(0.05)
        assert len(ring.seen) == 1, "only the valid request was sent"
        received, on = ring.seen[0]
        on.reply(RING_REPLY, received.request_id, b"\x01")
        await first
        assert connection.closed is False


@aio
async def test_nothing_is_admitted_past_max_in_flight_the_rest_wait_in_order(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring, max_in_flight=2)
        answers = [
            asyncio.ensure_future(
                connection.request(KEYED, bytes([index]), request_id=request_id(index + 1))
            )
            for index in range(5)
        ]
        await until(lambda: len(ring.seen) == 2, "two requests to arrive")
        await asyncio.sleep(0.06)
        assert len(ring.seen) == 2, "only two requests reached the server"
        assert connection.in_flight == 2
        assert connection.queued == 3
        for served in range(5):
            await until(arrived(ring, served), f"request {served}")
            received, on = ring.seen[served]
            assert received.payload[0] == served, "requests arrive in the order they were made"
            assert connection.in_flight <= 2
            on.reply(RING_REPLY, received.request_id, bytes([served]))
        frames = await asyncio.gather(*answers)
        assert [answered.payload[0] for answered in frames] == [0, 1, 2, 3, 4]


# ---- a full socket stops admission -------------------------------------------------------------


@aio
async def test_a_full_socket_stops_admission_until_the_server_takes_bytes_again(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(answer=True)
        connection = await world.dial(ring)
        ring.server.connections[0].pause()
        answers = [asyncio.ensure_future(connection.request(KEYED, MEBIBYTE)) for _ in range(64)]
        await until(lambda: connection.blocked, "the socket to fill", limit=5.0)
        await asyncio.sleep(0.05)
        assert connection.blocked is True
        assert connection.queued > 0, "requests wait outside the socket"
        assert connection.in_flight + connection.queued == 64
        written = connection.in_flight
        late = asyncio.ensure_future(connection.request(KEYED, bytes([1, 2, 3, 4])))
        await asyncio.sleep(0)
        assert connection.in_flight == written, "a request made now is not written"
        ring.server.connections[0].resume()
        frames = await asyncio.gather(*answers, late)
        assert len(frames) == 65
        assert connection.queued == 0
        assert connection.blocked is False


@aio
async def test_a_socket_that_takes_no_bytes_for_the_stall_limit_is_ended_and_every_request_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring, write_stall=0.12)
        ring.server.connections[0].pause()
        answers = [asyncio.ensure_future(connection.request(KEYED, MEBIBYTE)) for _ in range(64)]
        settled = await asyncio.gather(*answers, return_exceptions=True)
        assert all(isinstance(result, errors.ConnectionFailedError) for result in settled)
        reason = settled[0]
        assert isinstance(reason, errors.ConnectionFailedError)
        assert "took no bytes for 120 ms" in str(reason)
        assert "pool_size" in str(reason)
        assert connection.closed is True


# ---- a caller's deadline never ends the connection ---------------------------------------------


@aio
async def test_a_callers_timeout_ends_that_request_and_nothing_else_and_the_late_reply_is_dropped(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        error = await failure_of(
            connection.request(KEYED, b"\x01", request_id=request_id(1), timeout=0.04)
        )
        assert isinstance(error, errors.RequestTimeoutError)
        assert "the server may or may not have applied it" in str(error)
        assert "same request id" in str(error)
        assert error.write_outcome == "unknown"
        assert connection.closed is False
        assert connection.in_flight == 0, "the id is forgotten"
        received, on = ring.seen[0]
        on.reply(RING_REPLY, received.request_id, b"\xdd")
        following = asyncio.ensure_future(
            connection.request(KEYED, b"\x02", request_id=request_id(2))
        )
        await until(lambda: len(ring.seen) == 2, "the next request")
        second, second_on = ring.seen[1]
        second_on.reply(RING_REPLY, second.request_id, b"\x22")
        assert (await following).payload == b"\x22"
        assert connection.closed is False


@aio
async def test_a_cancelled_caller_ends_its_own_wait_and_nothing_else(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring(answer=True)
        connection = await world.dial(ring)
        stuck = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        stuck.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stuck
        assert connection.closed is False
        assert connection.in_flight == 0
        answered = await connection.request(KEYED, bytes([5, 6, 7, 8]))
        assert answered.payload == bytes([5, 6, 7, 8])


@aio
async def test_a_deadline_that_comes_while_a_request_waits_for_a_slot_leaves_it_unsent(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring, max_in_flight=1)
        holder = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the first request")
        waiting = await failure_of(
            connection.request(KEYED, b"\x02", request_id=request_id(2), timeout=0.04)
        )
        assert isinstance(waiting, errors.RequestTimeoutError)
        assert waiting.write_outcome == "not_applied"
        assert connection.queued == 0
        assert connection.closed is False
        assert len(ring.seen) == 1, "the request that never got a slot was never sent"
        received, on = ring.seen[0]
        on.reply(RING_REPLY, received.request_id, b"\x01")
        await holder


@aio
async def test_a_caller_cancelled_while_it_waits_for_a_slot_is_never_sent(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring, max_in_flight=1)
        holder = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the first request")
        waiting = asyncio.ensure_future(
            connection.request(KEYED, b"\x02", request_id=request_id(2))
        )
        await until(lambda: connection.queued == 1, "the second request to queue")
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        assert connection.queued == 0
        received, on = ring.seen[0]
        on.reply(RING_REPLY, received.request_id, b"\x01")
        await holder
        await asyncio.sleep(0.05)
        assert len(ring.seen) == 1, "a cancelled request that never got a slot was never sent"


# ---- the connection ends -----------------------------------------------------------------------


@aio
async def test_a_server_that_closes_the_socket_fails_every_request_in_flight_with_one_error(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        answers = [
            asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1))),
            asyncio.ensure_future(connection.request(KEYED, b"\x02", request_id=request_id(2))),
        ]
        await until(lambda: len(ring.seen) == 2, "both requests")
        ring.server.connections[0].destroy()
        settled = await asyncio.gather(*answers, return_exceptions=True)
        assert all(isinstance(result, errors.ConnectionFailedError) for result in settled)
        assert settled[0] is settled[1], "the same error for both"
        assert connection.closed is True
        later = await failure_of(connection.request(KEYED, b"\x03"))
        assert isinstance(later, errors.ConnectionFailedError)
        assert later.write_outcome == "not_applied"


@aio
async def test_an_error_that_says_the_login_is_gone_ends_the_connection_after_it_is_delivered(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        answer = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the request")
        received, on = ring.seen[0]
        on.reply_doc(
            opcodes.ERROR, received.request_id, {"code": 12, "message": "not authenticated"}
        )
        reply = await answer
        assert reply.opcode == opcodes.ERROR
        await until(lambda: connection.closed, "the connection to end")
        later = await failure_of(connection.request(KEYED, b"\x02"))
        assert isinstance(later, errors.ConnectionFailedError)
        assert "revoked the login" in str(later)


@aio
async def test_an_error_frame_with_no_request_id_ends_the_connection_with_the_servers_own_words(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        answer = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the request")
        ring.seen[0][1].reply_doc(
            opcodes.ERROR,
            bytes(16),
            {
                "code": 13,
                "message": "server connection limit reached (1000, HOARDDB_TCP_MAX_CONNS); "
                "retry shortly",
            },
        )
        error = await failure_of(answer)
        assert isinstance(error, TooManyConnectionsError)
        assert connection.closed is True


@aio
async def test_bytes_that_are_not_a_frame_end_the_connection_with_a_protocol_error(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        answer = asyncio.ensure_future(connection.request(KEYED, b"\x01", request_id=request_id(1)))
        await until(lambda: len(ring.seen) == 1, "the request")
        ring.seen[0][1].write_raw(bytes([9, 255, 255, 255, 255, 0]))
        error = await failure_of(answer)
        assert isinstance(error, errors.ProtocolError)
        assert connection.closed is True


def live_timers() -> int:
    loop = asyncio.get_running_loop()
    scheduled = cast(
        "list[asyncio.TimerHandle]",
        loop._scheduled,  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue]
    )
    return len([handle for handle in scheduled if not handle.cancelled()])


@aio
async def test_close_refuses_what_is_in_flight_and_what_waits_and_leaves_no_timer(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        before = live_timers()
        connection = await world.dial(ring, max_in_flight=1, write_stall=5.0)
        reasons: list[BaseException | None] = []
        connection.on_close(reasons.append)
        in_flight = asyncio.ensure_future(
            connection.request(KEYED, b"\x01", request_id=request_id(1), timeout=60)
        )
        waiting = asyncio.ensure_future(
            connection.request(KEYED, b"\x02", request_id=request_id(2), timeout=60)
        )
        await until(lambda: len(ring.seen) == 1, "the first request")
        connection.close()
        connection.close()
        settled = await asyncio.gather(in_flight, waiting, return_exceptions=True)
        assert all(isinstance(result, errors.ClientClosedError) for result in settled)
        first, second = settled
        assert isinstance(first, errors.HoardDBError) and first.write_outcome == "unknown"
        assert isinstance(second, errors.HoardDBError) and second.write_outcome == "not_applied"
        assert connection.closed is True
        assert reasons == [None], "the caller closed it: no reason, called once"
        await until(lambda: ring.server.connections[0].closed, "the server to see the close")
        await asyncio.sleep(0.02)
        assert live_timers() <= before, f"{live_timers() - before} timers left after close"
        after = await failure_of(connection.request(KEYED, b"\x03"))
        assert isinstance(after, errors.ClientClosedError)


@aio
async def test_a_close_listener_added_after_the_end_is_called_at_once_with_the_reason(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring = await world.ring()
        connection = await world.dial(ring)
        ring.server.connections[0].destroy()
        await until(lambda: connection.closed, "the connection to end")
        reasons: list[BaseException | None] = []
        connection.on_close(reasons.append)
        assert len(reasons) == 1
        assert isinstance(reasons[0], errors.ConnectionFailedError)
