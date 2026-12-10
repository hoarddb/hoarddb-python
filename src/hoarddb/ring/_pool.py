# SPDX-License-Identifier: Apache-2.0
"""The pool of one member: the connections a client keeps to one member address.

The Go driver's ring pool and link are the reference, rule for rule; Node's pool.ts is the model.
What differs is the machinery: tasks on one event loop and no threads, so a link needs no lock,
only "one dial at a time" (one task) and the pick rule reads a snapshot nobody can change under
it, because nothing is awaited between the read and the count.

The rules that break silently when they are broken:

- a connection opens only when the load needs it, so an idle client is one connection per member;
- a caller's timeout or cancellation ends that caller's wait and never the connection;
- a request id is in flight for the whole client, not per connection, so it is claimed before a
  link is chosen;
- a request is counted against the link it picked before anything is awaited, so a burst made in
  one turn of the loop is spread and not queued behind one idle-looking link;
- the redial ladder is forgotten only when the server has answered a request on the new
  connection: a login the server accepts and then drops proves nothing, and forgetting the ladder
  on it is a hot loop;
- a server that refuses a growth dial at its per-address limit does not fail the call that asked
  for it, and the slot is held for CAP_HOLD seconds instead of being asked again on the ladder.

Nothing starts a task or a timer that outlives a call, and close() cancels every one.
"""

from __future__ import annotations

import asyncio
import copy
import random
import time
import warnings
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final, Literal, cast

from hoarddb import errors
from hoarddb._bson import deserialize
from hoarddb._core import frame, opcodes
from hoarddb._deadline import Deadline
from hoarddb.ring._connection import (
    TOO_MANY_CONNECTIONS_FIX,
    RingConnection,
    TooManyConnectionsError,
    not_sent,
)
from hoarddb.ring._failure import DialFailure, MemberStatus, classify_dial, dial_rule

# The connections a client keeps to one member when the caller names no size. 8 fully grown
# clients on one host reach the server's 64 per source address.
DEFAULT_POOL_SIZE: Final = 8
# The wait before the second dial after a connection that was never answered: 10 ms, doubling to
# 1 s, each cut by up to half.
REDIAL_BACKOFF_MIN_MS: Final = 10
REDIAL_BACKOFF_MAX_MS: Final = 1000
# How long a pool slot waits before it dials again after the server refused it for its
# per-address connection limit, in seconds.
CAP_HOLD: Final = 30.0
# Bounds every dial but the first: a member that does not answer is found dead in seconds and its
# keys go to the next copy.
MEMBER_DIAL_TIMEOUT: Final = 5.0
# A call with no time of its own is bounded by this much, for the whole call (30 s, as the Go
# driver).
DEFAULT_REQUEST_TIMEOUT: Final = 30.0

_NOT_AUTHENTICATED_CODE: Final = 0x0C

_Waited = Literal["settled", "elapsed", "deadline", "closed"]


def redial_backoff_ms(previous: int) -> int:
    """The next step of the redial ladder after ``previous`` (0 before the first failure)."""
    if previous == 0:
        return REDIAL_BACKOFF_MIN_MS
    return min(previous * 2, REDIAL_BACKOFF_MAX_MS)


def jittered_backoff_ms(backoff: int, random: Callable[[], float]) -> int:
    """``backoff`` cut by up to half, so clients that lost one node together do not dial it in
    step. ``random`` is in [0, 1)."""
    half = backoff // 2
    return min(backoff, half + int(random() * (half + 1)))


@dataclass(frozen=True, slots=True)
class LinkLoad:
    """What the pick rule reads of one link. ``dial_at`` is when its next redial may start, on
    the monotonic clock, 0 for now."""

    pending: int
    up: bool
    dial_at: float


def pick_index(loads: list[LinkLoad], now: float) -> int:
    """The link the next request goes out on, as an index, by the rule that keeps an idle client
    at one connection per member while a busy one uses its whole pool:

    1. the up link with the fewest requests waiting (lowest index on a tie), when that link has
       none: nothing is queued behind it, so it is the fastest one there is;
    2. else a link that is not up and whose next redial is not in the future: its first request
       dials it, which is how the pool grows under load;
    3. else the up link with the fewest requests waiting: the pool has grown as far as it may and
       a call goes out rather than waiting for a dial;
    4. else, with no link up, the one whose redial may start first, so a call waits the shortest
       backoff there is.
    """
    busiest = -1
    busiest_pending = 0
    earliest = -1
    earliest_at = 0.0
    for index, load in enumerate(loads):
        if load.up:
            if load.pending == 0:
                return index
            if busiest < 0 or load.pending < busiest_pending:
                busiest = index
                busiest_pending = load.pending
            continue
        if not load.dial_at > now:
            return index
        if earliest < 0 or load.dial_at < earliest_at:
            earliest = index
            earliest_at = load.dial_at
    return busiest if busiest >= 0 else earliest


# How long aclose waits for a peer to answer the TLS shutdown before it drops the socket.
CLOSE_WAIT_SECONDS = 1.0


class PoolAtCapWarning(UserWarning):
    """A growth dial the server refused at its per-address connection limit."""


@dataclass(frozen=True, slots=True)
class PoolWarning:
    """The record of a growth dial the server refused at its per-address limit."""

    address: str
    # Connections of the pool that are up.
    open: int
    pool_size: int
    message: str
    fix: str


class IdClaims:
    """The request ids in flight for one client, whichever connection carries them."""

    def __init__(self) -> None:
        self._held: set[bytes] = set()

    @property
    def size(self) -> int:
        """How many ids are in flight."""
        return len(self._held)

    def claim(self, request_id: bytes) -> None:
        """Refuses an id that is already in flight; the request that carried it was not sent."""
        if request_id in self._held:
            raise errors.InvalidArgumentError(
                f"request id {request_id.hex()} is already in flight on this client; ids must be "
                "unique among the requests waiting for an answer. Nothing was sent",
                operation="request",
                request_id=request_id.hex(),
                write_outcome="not_applied",
            )
        self._held.add(request_id)

    def release(self, request_id: bytes) -> None:
        """Forgets an id once its request is answered or has failed."""
        self._held.discard(request_id)


def _emit_warning(warning: PoolWarning) -> None:
    warnings.warn(
        f"{warning.message} ({warning.address}: {warning.open} of {warning.pool_size} "
        f"connections open). {warning.fix}",
        PoolAtCapWarning,
        stacklevel=2,
    )


class PoolContext:
    """What every pool of one client shares: the request ids in flight and the one warning at the
    server's limit."""

    def __init__(self, warn: Callable[[PoolWarning], None] | None = None) -> None:
        self.claims = IdClaims()
        self._warn = warn or _emit_warning
        self._warned = False
        self._rejected: Exception | None = None

    def reject(self, error: Exception) -> None:
        """A login the server rejected is final for the whole client: dialling again with the
        same user and password cannot succeed."""
        if self._rejected is None:
            self._rejected = error

    @property
    def rejected(self) -> Exception | None:
        """The login rejection every later call returns, or None."""
        return self._rejected

    def warn_at_cap(self, warning: PoolWarning) -> None:
        """One record per client, however many slots the server refused: the pool keeps serving
        on the connections it has."""
        if self._warned:
            return
        self._warned = True
        self._warn(warning)


@dataclass(frozen=True, slots=True)
class LinkState:
    """What a test or a status line may read of a link."""

    up: bool
    pending: int
    dial_at: float
    backoff_ms: int
    proven: bool
    last_dial_error: Exception | None


@dataclass(frozen=True, slots=True)
class MemberPoolOptions:
    """What a pool needs."""

    # ``host:port``, as the trust store writes it.
    address: str
    # How many connections the pool may hold, 1 or more.
    size: int
    # Opens one trusted, logged-in connection. Cancelled when the pool closes.
    dial: Callable[[], Awaitable[RingConnection]]
    context: PoolContext
    request_timeout: float | None = None
    # A source in [0, 1) for the jitter of the ladder.
    random: Callable[[], float] | None = None


def _login_revoked(received: frame.Frame) -> bool:
    """NOT_AUTHENTICATED: the server refused the request unapplied because this connection's
    login was revoked."""
    if received.opcode != opcodes.ERROR:
        return False
    try:
        code = deserialize(received.payload).get("code")
    except errors.HoardDBError:
        return False
    return code == _NOT_AUTHENTICATED_CODE


class _SlotBusyError(Exception):
    """A link's refusal to dial because another caller is dialling it, or it waits out its
    backoff: the caller uses another link."""


class Link:
    """One slot of a pool: at most one connection, with the redial state that goes with it. A
    slot that was never dialled has no connection and costs nothing."""

    def __init__(self, pool: MemberPool) -> None:
        self._pool = pool
        self._connection: RingConnection | None = None
        self._closed = False
        self._dialing: asyncio.Task[None] | None = None
        self._backoff_ms = 0
        self._next_redial_at = 0.0
        self._last_dial_error: Exception | None = None
        self._retired: Exception | None = None
        self._proven = False
        # Requests that chose this link and have not reached its connection yet. Without them
        # every request of one burst would see the same idle link and take it.
        self._reserved = 0

    @property
    def connection(self) -> RingConnection | None:
        """The connection of the slot, or None when it has none."""
        return self._connection

    @property
    def up(self) -> bool:
        """Whether the link has an open connection."""
        return self._connection is not None and not self._connection.closed

    def load(self) -> LinkLoad:
        """What the pick rule reads."""
        connection = self._connection
        waiting = 0 if connection is None else connection.in_flight + connection.queued
        return LinkLoad(self._reserved + waiting, self.up, self._next_redial_at)

    def snapshot(self) -> LinkState:
        """The link's state, for a test or a status line."""
        load = self.load()
        return LinkState(
            load.up,
            load.pending,
            load.dial_at,
            self._backoff_ms,
            self._proven,
            self._last_dial_error,
        )

    def pending_dial(self) -> asyncio.Task[None] | None:
        """The dial in progress, if any."""
        return self._dialing

    def install(self, connection: RingConnection) -> None:
        """Makes ``connection`` this link's connection. The first reply on it is what proves it."""
        self._connection = connection
        self._proven = False
        self._last_dial_error = None
        self._pool.note_connected()
        connection.on_close(lambda reason: self._ended(connection, reason))
        connection.on_first_reply(lambda: self._answered(connection))

    def close(self) -> None:
        """Ends the link for good: its connection closes and every request on it fails with
        ClientClosedError."""
        self._closed = True
        connection = self._connection
        self._connection = None
        if self._dialing is not None:
            self._dialing.cancel()
        if connection is not None:
            connection.close()

    def retire(self, reason: errors.HoardDBError) -> None:
        """Ends the link for good while the client stays open: see ``MemberPool.retire``."""
        self._closed = True
        self._retired = reason
        connection = self._connection
        self._connection = None
        if self._dialing is not None:
            self._dialing.cancel()
        if connection is not None:
            connection.retire(reason)

    async def dial(self, deadline: Deadline, patient: bool) -> None:
        """Makes sure the link has a connection. A patient caller (the only one that has nothing
        else to use) waits for another caller's dial and for the backoff, each only until its own
        deadline; one that is not patient never queues behind a dial or waits out a backoff: it is
        told the slot is busy."""
        pool = self._pool
        while True:
            if self._closed:
                raise self._gone()
            if self.up:
                return
            rejected = pool.options.context.rejected
            if rejected is not None:
                raise rejected
            if self._dialing is not None:
                if not patient:
                    raise _SlotBusyError
                outcome = await pool.wait_for(self._dialing, None, deadline)
                if outcome != "settled":
                    raise self._cut_off(outcome, deadline)
                continue
            wait = self._next_redial_at - time.monotonic()
            if wait <= 0:
                break
            if not patient:
                raise _SlotBusyError
            # A slot the server refused for its limit is held, and a caller with less time left
            # than that hold owes is told why at once.
            left = deadline.remaining()
            if self._last_dial_error is not None and left is not None and wait > left:
                raise self._last_dial_error
            outcome = await pool.wait_for(None, wait, deadline)
            if outcome != "elapsed":
                raise self._cut_off(outcome, deadline)
        attempt = asyncio.get_running_loop().create_task(self._attempt(deadline))
        self._dialing = attempt
        attempt.add_done_callback(self._dial_done)
        # Shielded: a caller that gives up must not end a dial other callers wait on.
        await asyncio.shield(attempt)

    def reserve(self) -> None:
        """Counts a request that chose this link; its roundtrip releases it once the request is
        on the connection, or failed to get there."""
        self._reserved += 1

    async def roundtrip(
        self, opcode: int, payload: bytes, request_id: bytes, deadline: Deadline
    ) -> frame.Frame:
        """Sends one request on this link's connection, dialling it first if it has none, and
        waits for the frame that answers it. The caller reserved the link (``reserve``)."""
        try:
            await self.dial(deadline, True)
            connection = self._connection
            assert connection is not None  # up was just checked, with nothing awaited since
            remaining = deadline.remaining()
            if remaining is not None and remaining <= 0:
                raise self._cut_off("deadline", deadline)
            entry = connection.submit(opcode, payload, request_id=request_id, timeout=remaining)
        finally:
            self._reserved -= 1
        return await connection.wait(entry)

    def _dial_done(self, attempt: asyncio.Task[None]) -> None:
        if self._dialing is attempt:
            self._dialing = None
        if not attempt.cancelled():
            attempt.exception()  # retrieved: whoever waited has the error, nobody else needs it

    async def _attempt(self, deadline: Deadline) -> None:
        bound = max(0.001, deadline.cap(MEMBER_DIAL_TIMEOUT))
        try:
            async with asyncio.timeout(bound):
                connection = await self._pool.options.dial()
        except asyncio.CancelledError:
            if self._closed or self._pool.closed:
                raise self._gone() from None
            raise
        except Exception as error:
            raise self._dial_failed(error, deadline) from None
        if self._closed:
            connection.close()
            raise self._gone()
        self.install(connection)

    def _dial_failed(self, error: Exception, deadline: Deadline) -> Exception:
        """What a failed dial means for this link's next redial and the member's status
        (``_failure``), and the error the caller gets."""
        if self._closed or self._pool.closed:
            return self._gone()
        left = deadline.remaining()
        kind = classify_dial(error, left is not None and left <= 0.001)
        rule = dial_rule(kind)
        self._pool.note_dial(kind)
        if kind == "caller_gave_up":
            return self._cut_off("deadline", deadline)
        failure: errors.HoardDBError
        if isinstance(error, errors.HoardDBError):
            # The connection layer words a refusal of the login as "unknown" (a request may have
            # been on it); a dial carries no request, so the call's own copy says none was sent.
            failure = copy.copy(error)
            failure.write_outcome = "not_applied"
        else:
            failure = not_sent(
                errors.ConnectionFailedError(
                    f"Could not connect to {self._pool.address}: {error or type(error).__name__}",
                    operation="connect",
                    target=self._pool.address,
                    retryable=True,
                )
            )
            failure.__cause__ = error
        if rule.final:
            self._pool.options.context.reject(failure)
            return failure
        self._last_dial_error = failure
        if rule.ladder == "held":
            self._next_redial_at = time.monotonic() + CAP_HOLD
        elif rule.ladder == "advances":
            self._note_redial_failure()
        return failure

    def _gone(self) -> errors.HoardDBError:
        """What a request gets from a link that was ended for good: the client is closed, or its
        member left."""
        retired = self._retired
        if retired is None:
            return self._pool.closed_error()
        gone = not_sent(
            errors.ConnectionFailedError(
                retired.message if isinstance(retired, errors.HoardDBError) else str(retired),
                operation="request",
                target=self._pool.address,
            )
        )
        gone.__cause__ = retired
        return gone

    def _note_redial_failure(self) -> None:
        self._backoff_ms = redial_backoff_ms(self._backoff_ms)
        wait = jittered_backoff_ms(self._backoff_ms, self._pool.random)
        self._next_redial_at = time.monotonic() + wait / 1000

    def _ended(self, connection: RingConnection, reason: BaseException | None) -> None:
        if self._connection is not connection:
            return
        self._connection = None
        # A connection that ended before the server answered a request on it starts the ladder;
        # one that was proven, and one the caller closed, add no wait.
        if not self._proven and not self._closed and reason is not None:
            self._note_redial_failure()

    def _answered(self, connection: RingConnection) -> None:
        if self._connection is not connection or self._proven:
            return
        self._proven = True
        self._backoff_ms = 0
        self._next_redial_at = 0.0

    def _cut_off(self, verdict: _Waited, deadline: Deadline) -> errors.HoardDBError:
        """The error of a wait the call's own time or the pool's close ended; nothing was sent."""
        if verdict == "closed":
            return self._pool.closed_error()
        seconds = round((deadline.seconds or 0) * 1000)
        return not_sent(
            errors.RequestTimeoutError(
                f"the call to {self._pool.address} had no time left before a connection was "
                f"ready ({seconds} ms). Nothing was sent",
                operation="request",
                target=self._pool.address,
            )
        )


class MemberPool:
    """The set of connections one client keeps to one member address. Links are made when the
    pool is, and dialled as they are needed."""

    def __init__(self, options: MemberPoolOptions) -> None:
        size = cast("object", options.size)  # the type says int; a float or a bool is refused
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise errors.ConfigError(
                f"a pool of {options.size} connections for {options.address}: a pool holds 1 or "
                f"more. Use the default of {DEFAULT_POOL_SIZE}, or a whole number from 1 up",
                code="INVALID_OPTIONS",
                operation="connect",
            )
        self.options = options
        self.random: Callable[[], float] = options.random or random.random
        self.links: list[Link] = [Link(self) for _ in range(options.size)]
        # Set when the pool closes: it ends every wait of the pool.
        self._life: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._status: MemberStatus = "reachable"
        # The connections close() ended: aclose waits until each has released its socket.
        self._ending: list[RingConnection] = []

    @property
    def status(self) -> MemberStatus:
        """What this client knows about reaching the member."""
        return self._status

    def note_dial(self, kind: DialFailure) -> None:
        """Records what a failed dial means for the member. A dial that failed while another link
        of the pool is up says the pool cannot grow, not that the member is gone, so it changes
        nothing."""
        marked = dial_rule(kind).status
        if marked == "unchanged" or self.open_links() > 0:
            return
        self._status = marked

    def note_connected(self) -> None:
        """A dial to the member succeeded: whatever mark it had is cleared."""
        self._status = "reachable"

    def retire(self, member_id: str) -> None:
        """Ends every link because the member left the cluster, while the client stays open. A
        request waiting on a link is told its connection ended after the request was sent, so a
        read goes to another node and a write is reported with its outcome unknown; one that
        reaches the pool afterwards was never sent. Neither is told that the client is closed,
        which it is not."""
        reason = errors.ConnectionFailedError(
            f"the connection to {self.address} was closed because member {member_id} left the "
            "cluster",
            operation="connect",
            target=self.address,
        )
        for link in self.links:
            link.retire(reason)

    @property
    def address(self) -> str:
        """The member's ``host:port``."""
        return self.options.address

    @property
    def closed(self) -> bool:
        """Whether the pool was closed."""
        return self._life.done()

    def adopt(self, connection: RingConnection) -> None:
        """The connection the client's first dial opened becomes the first link's."""
        self.links[0].install(connection)

    def open_links(self) -> int:
        """How many links have a connection right now."""
        return sum(1 for link in self.links if link.up)

    def pick(self) -> Link:
        """The link the next request goes out on (``pick_index``)."""
        return self.links[pick_index([link.load() for link in self.links], time.monotonic())]

    def closed_error(self) -> errors.ClientClosedError:
        """What a request gets from a pool that was closed; it was not sent."""
        return not_sent(
            errors.ClientClosedError(
                f"The client was closed, so the request to {self.address} was not sent. "
                "Connect again to send it",
                operation="request",
                target=self.address,
            )
        )

    async def wait_for(
        self,
        settle: asyncio.Future[None] | asyncio.Task[None] | None,
        seconds: float | None,
        deadline: Deadline,
    ) -> _Waited:
        """Waits for ``settle`` (or, with none, ``seconds``), or until the call's time is up or
        the pool closes: whichever comes first. ``seconds`` None waits for ``settle`` alone. No
        timer is left running whichever way it ends."""
        left = deadline.remaining()
        if seconds is None:
            limited = left is not None
            wait = left
        else:
            limited = left is not None and left <= seconds
            wait = seconds if left is None else min(seconds, left)
        if self.closed:
            return "closed"
        waiting: set[asyncio.Future[None]] = {self._life}
        if settle is not None:
            waiting.add(settle)
        done, _ = await asyncio.wait(
            waiting,
            timeout=None if wait is None else max(0.0, wait),
            return_when=asyncio.FIRST_COMPLETED,
        )
        if self._life in done:
            return "closed"
        if settle is not None and settle in done:
            return "settled"
        return "deadline" if limited else "elapsed"

    async def roundtrip(
        self, opcode: int, payload: bytes, request_id: bytes, timeout: float | None = None
    ) -> frame.Frame:
        """Sends one frame on the link ``acquire`` chose and waits for the frame that answers it.
        A call with no time of its own gets the pool's request timeout for the whole of it, the
        dial included. The request id is claimed for the whole client first, so the same id cannot
        be in flight on two connections at once."""
        if self.closed:
            raise self.closed_error()
        if timeout is None:
            timeout = self.options.request_timeout
        deadline = Deadline(DEFAULT_REQUEST_TIMEOUT if timeout is None else timeout)
        claims = self.options.context.claims
        claims.claim(request_id)
        try:
            chosen = await self.acquire(deadline)
            reply = await chosen.roundtrip(opcode, payload, request_id, deadline)
            if not _login_revoked(reply):
                return reply
            # NOT_AUTHENTICATED: refused unapplied because this connection's login was revoked,
            # and the connection ended. Sent once more, under the same id, on a connection that
            # logs in afresh; a second refusal is returned as it came.
            again = await self.acquire(deadline)
            return await again.roundtrip(opcode, payload, request_id, deadline)
        finally:
            claims.release(request_id)

    async def acquire(self, deadline: Deadline) -> Link:
        """The link the next request goes out on, with a connection, reserved for the caller. A
        dial that fails while another link of the pool is up is not passed on: the call goes out
        on that link, so a pool that cannot grow keeps serving on what it has."""
        chosen = self.pick()
        # Reserved before anything is awaited: the next caller of this turn picks after this one
        # has counted.
        if chosen.up:
            chosen.reserve()
            return chosen
        alternate = self._least_busy_up()
        if alternate is None:
            await chosen.dial(deadline, True)
            chosen.reserve()
            return chosen
        try:
            await chosen.dial(deadline, False)
        except TooManyConnectionsError:
            # A growth dial the server has no room for: one record names the cap and the fix, and
            # the slot is held so the next call does not ask again.
            self.options.context.warn_at_cap(
                PoolWarning(
                    address=self.address,
                    open=self.open_links(),
                    pool_size=len(self.links),
                    message=(
                        "the server's per-address connection limit is reached; this client "
                        "keeps to the connections it has"
                    ),
                    fix=TOO_MANY_CONNECTIONS_FIX,
                )
            )
        except (_SlotBusyError, errors.HoardDBError):
            pass  # the call goes out on a link that is up, below
        else:
            chosen.reserve()
            return chosen
        # A refused growth dial may have left the alternate gone too: the pick is read again.
        fallback = self._least_busy_up()
        if fallback is None:
            await chosen.dial(deadline, True)
            chosen.reserve()
            return chosen
        fallback.reserve()
        return fallback

    def close(self) -> None:
        """Ends every link of the pool for good, dialled or not, and every dial and wait in
        progress. Safe to call twice."""
        if not self._life.done():
            self._life.set_result(None)
        for link in self.links:
            if link.connection is not None:
                self._ending.append(link.connection)
            link.close()

    async def aclose(self) -> None:
        """``close``, then waits for the dial tasks it cancelled and for every socket to be
        released, so nothing is left running or open."""
        dials = [task for link in self.links if (task := link.pending_dial()) is not None]
        self.close()
        await asyncio.gather(
            *dials,
            *(connection.wait_closed(CLOSE_WAIT_SECONDS) for connection in self._ending),
            return_exceptions=True,
        )

    def _least_busy_up(self) -> Link | None:
        least: Link | None = None
        least_pending = 0
        for link in self.links:
            load = link.load()
            if load.up and (least is None or load.pending < least_pending):
                least = link
                least_pending = load.pending
        return least
