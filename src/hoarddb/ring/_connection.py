# SPDX-License-Identifier: Apache-2.0
"""One socket to one ring member: trust, the login, and requests in flight matched by id.

The dial is the order that keeps a password safe: the TLS handshake, then the key is judged (the
pin, the known servers, the program's callback), and only then is anything written. A node that is
not trusted is sent nothing and its bytes are not read. Then the login runs on the socket, and the
connection is open.

An open connection carries many requests at once. A request is written when a slot is free (at most
``max_in_flight`` are unanswered), its reply is matched to it by request id whatever the order the
replies come in, and a reply nobody waits for any more is dropped. A socket that is not taking
bytes stops admission, and a socket that takes none for the stall limit is ended and every request
refused, so a stuck server cannot hold a whole client. A caller's timeout or cancellation ends only
that caller's wait, never the connection. Go's internal/ring connection is the reference.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import logging
import socket
import ssl
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Final, TypeVar, cast

from hoarddb import errors
from hoarddb._bson import deserialize
from hoarddb._core import frame, opcodes
from hoarddb._core.uri import HostPort
from hoarddb._netutil import describe, tune_socket
from hoarddb._trust import connect, der, fingerprint
from hoarddb.options import TlsOptions
from hoarddb.ring._login import LoginFrame, RingLogin

DEFAULT_MAX_IN_FLIGHT: int = 256
DEFAULT_WRITE_STALL_SECONDS: float = 1.0

# ERROR codes of the older table that end a connection.
_CAP_CODE: Final = 0x0D
_NOT_AUTHENTICATED_CODE: Final = 0x0C

_ErrorT = TypeVar("_ErrorT", bound=errors.HoardDBError)

TOO_MANY_CONNECTIONS_FIX: str = (
    "The server caps the connections from one client address, and a client opens 8 connections to "
    "each member by default, so a few clients on one host reach the cap: lower pool_size, close "
    "clients you no longer use, or raise HOARDDB_TCP_MAX_CONNS_PER_IP on the server and restart it"
)


class TooManyConnectionsError(errors.OverloadedError):
    """The server refused the connection because this client address holds too many already."""


def not_sent(error: _ErrorT) -> _ErrorT:
    """Marks an error as one that left no byte of the request on any connection, unless it
    already says what became of the request."""
    if error.write_outcome is None:
        error.write_outcome = "not_applied"
    return error


@dataclass(frozen=True, slots=True)
class RingConnectionOptions:
    """What one dial needs."""

    host: HostPort
    login: RingLogin
    tls: TlsOptions
    # The pinned key fingerprint, or None to decide by the known servers file and the callback.
    pin: str | None = None
    # Seconds for the whole dial: connect, handshake, trust and login.
    dial_timeout: float = 10.0
    # Requests written and not yet answered; more wait their turn.
    max_in_flight: int = DEFAULT_MAX_IN_FLIGHT
    # Seconds a socket may take no bytes while requests wait before it is ended.
    write_stall: float = DEFAULT_WRITE_STALL_SECONDS
    logger: logging.Logger | None = None


@dataclass(eq=False, slots=True)
class _Entry:
    request_id: bytes
    header: bytes
    payload: bytes
    reply: asyncio.Future[frame.Frame]
    sent: bool = False
    released: bool = False
    timer: asyncio.TimerHandle | None = None


@dataclass(slots=True)
class _Words:
    """What the server said in an ERROR frame, as far as a connection needs it."""

    code: int | None = None
    message: str = ""
    fields: dict[str, object] = field(default_factory=dict[str, object])


def _words_of(payload: bytes) -> _Words:
    try:
        document = deserialize(payload)
    except errors.HoardDBError:
        return _Words()
    code = document.get("code")
    message = document.get("message")
    return _Words(
        code=code if isinstance(code, int) and not isinstance(code, bool) else None,
        message=message if isinstance(message, str) else "",
    )


class _LoginPipe:
    """The login's view of a connection: one frame out, the frame that answers it back."""

    def __init__(self, connection: RingConnection) -> None:
        self._connection = connection

    async def exchange(self, opcode: int, payload: bytes) -> LoginFrame:
        return await self._connection.exchange_login_frame(opcode, payload)


class RingConnection(asyncio.Protocol):
    """A logged-in, trusted connection to one ring member. Make one with :meth:`dial`."""

    def __init__(self, options: RingConnectionOptions) -> None:
        self._options = options
        self._log = options.logger or logging.getLogger("hoarddb")
        self._address = str(options.host)
        self._transport: asyncio.Transport | None = None
        self._decoder = frame.FrameDecoder()
        self._pending: dict[bytes, _Entry] = {}
        self._queue: deque[_Entry] = deque()
        self._sent = 0
        self._blocked = False
        self._stall_timer: asyncio.TimerHandle | None = None
        self._reason: errors.HoardDBError | None = None
        self._closed = False
        self._ready = False
        self._answered = False
        self._first_reply: Callable[[], None] | None = None
        self._listeners: list[Callable[[BaseException | None], None]] = []
        self._fingerprint = ""
        self._password_min_length = 0
        # Set by connection_lost: the one moment the socket is released. close() only starts the
        # TLS shutdown, which takes the peer's answer and a turn of the loop.
        self._gone = asyncio.Event()

    # ---- what a caller can read -----------------------------------------------------------------

    @property
    def lost(self) -> bool:
        """Whether the transport has finished closing and its socket is released."""
        return self._gone.is_set()

    @property
    def address(self) -> str:
        """The member's ``host:port`` as dialled."""
        return self._address

    @property
    def fingerprint(self) -> str:
        """The fingerprint of the key the server presented."""
        return self._fingerprint

    @property
    def password_min_length(self) -> int:
        """The shortest new password the server accepts, from its login answer."""
        return self._password_min_length

    @property
    def in_flight(self) -> int:
        """Requests written and not yet answered."""
        return self._sent

    @property
    def queued(self) -> int:
        """Requests waiting for a slot or for the socket."""
        return len(self._queue)

    @property
    def blocked(self) -> bool:
        """Whether the socket is full and admission has stopped."""
        return self._blocked

    @property
    def closed(self) -> bool:
        """Whether the connection has ended, for whatever reason."""
        return self._closed

    @property
    def answered(self) -> bool:
        """Whether the server has sent any frame for a request on this connection. A login says
        nothing, so a pool does not forget its redial ladder on one."""
        return self._answered

    def on_first_reply(self, listener: Callable[[], None]) -> None:
        """Calls ``listener`` once, when the first frame that is not part of the login arrives
        (at once when one already has)."""
        if self._answered:
            listener()
        else:
            self._first_reply = listener

    # ---- dial -----------------------------------------------------------------------------------

    @classmethod
    async def dial(cls, options: RingConnectionOptions) -> RingConnection:
        """Connects, judges the server's key before anything is written, logs in, and returns the
        open connection. Raises what went wrong, with nothing left open."""
        connect.check_options(options.tls, options.pin)
        options.login.ready()
        connection = cls(options)
        try:
            async with asyncio.timeout(options.dial_timeout):
                await connection._open()
                await connection._log_in()
        except TimeoutError:
            connection._end(None, abort=True)
            raise errors.ConnectionFailedError(
                f"Connecting to {options.host} did not finish in "
                f"{round(options.dial_timeout * 1000)} ms (the connection, the key check and the "
                "login together). Check that the address is a hoardDB driver port and that the "
                "server is up",
                operation="connect",
                target=str(options.host),
                retryable=True,
            ) from None
        except BaseException:
            connection._end(None, abort=True)
            raise
        return connection

    async def _open(self) -> None:
        loop = asyncio.get_running_loop()
        host = self._options.host
        try:
            await loop.create_connection(
                lambda: self,
                host.host,
                host.port,
                ssl=connect.new_context(),
                server_hostname=host.host,
                ssl_handshake_timeout=self._options.dial_timeout,
            )
        except ssl.SSLError as bad:
            raise connect.handshake_failed(host, bad) from None
        except OSError as bad:
            raise errors.ConnectionFailedError(
                f"Cannot connect to {host}: {describe(bad)}. Check the address and that the "
                "server is running",
                operation="connect",
                target=str(host),
                retryable=True,
            ) from None
        assert self._transport is not None
        await self._judge_key(self._transport)
        self._transport.resume_reading()

    async def _judge_key(self, transport: asyncio.Transport) -> None:
        tls_object = cast("ssl.SSLObject", transport.get_extra_info("ssl_object"))
        host = self._options.host
        unknown = connect.vet(tls_object, host, self._options.pin, self._options.tls, self._log)
        if unknown is not None:
            callback = self._options.tls.on_unknown_server
            assert callback is not None
            # The type says bool; the asyncio client also takes a coroutine function.
            answer = cast("object", callback(unknown.server_key()))
            if inspect.isawaitable(answer):
                answer = cast("object", await answer)
            connect.settle(unknown, answer, self._log)
        certificate = tls_object.getpeercert(binary_form=True)
        if certificate:
            try:
                self._fingerprint = fingerprint.fingerprint_of_key(
                    der.ed25519_public_key(certificate)
                )
            except der.DerError:
                self._fingerprint = ""
        raw = transport.get_extra_info("socket")
        if raw is not None:
            tune_socket(cast("socket.socket", raw))

    async def _log_in(self) -> None:
        info = await self._options.login.exchange(_LoginPipe(self), self._address)
        self._password_min_length = info.password_min_length
        self._ready = True

    async def exchange_login_frame(self, opcode: int, payload: bytes) -> LoginFrame:
        if self._reason is not None:
            raise self._reason
        assert self._transport is not None
        request_id = frame.new_request_id()
        entry = _Entry(
            request_id,
            frame.encode_header(opcode, request_id, len(payload)),
            payload,
            asyncio.get_running_loop().create_future(),
        )
        self._pending[request_id] = entry
        entry.sent = True
        self._sent += 1
        try:
            self._write(entry)
            reply = await entry.reply
        finally:
            self._release(entry)
        if reply.opcode == opcodes.ERROR:
            words = _words_of(reply.payload)
            if words.code == _CAP_CODE:
                reason = self._cap_refusal(words.message)
                self._end(reason, abort=True)
                raise reason
        return LoginFrame(reply.opcode, reply.payload)

    # ---- requests -------------------------------------------------------------------------------

    async def request(
        self,
        opcode: int,
        payload: bytes,
        *,
        request_id: bytes | None = None,
        timeout: float | None = None,
    ) -> frame.Frame:
        """Sends one request and returns the frame that answers it. ``request_id`` is made when
        absent; pass one to send again under the same id. ``timeout`` (seconds) and task
        cancellation end this wait only: the connection and every other request go on."""
        return await self.wait(self.submit(opcode, payload, request_id=request_id, timeout=timeout))

    def submit(
        self,
        opcode: int,
        payload: bytes,
        *,
        request_id: bytes | None = None,
        timeout: float | None = None,
    ) -> _Entry:
        """Puts one request on the connection, at once and with nothing awaited, and returns the
        entry to wait on. A pool counts a request against a link until this has run, so a burst
        made in one turn of the loop sees the load of the requests before it."""
        if self._reason is not None:
            raise self._unsent(self._reason)
        if self._closed:
            raise errors.ClientClosedError(
                f"The connection to {self._address} is closed",
                operation="request",
                target=self._address,
                write_outcome="not_applied",
            )
        rid = request_id if request_id is not None else frame.new_request_id()
        header = self._header_for(opcode, rid, payload)
        entry = _Entry(rid, header, payload, asyncio.get_running_loop().create_future())
        self._pending[rid] = entry
        if timeout is not None:
            entry.timer = asyncio.get_running_loop().call_later(
                timeout, self._expire, entry, timeout
            )
        if self._queue or self._blocked or self._sent >= self._options.max_in_flight:
            self._queue.append(entry)
        else:
            self._admit(entry)
        return entry

    async def wait(self, entry: _Entry) -> frame.Frame:
        """The frame that answers a submitted request. Cancelling the task forgets the request."""
        try:
            return await entry.reply
        finally:
            self._release(entry)

    def _header_for(self, opcode: int, rid: bytes, payload: bytes) -> bytes:
        if rid == bytes(frame.REQUEST_ID_SIZE):
            raise errors.InvalidArgumentError(
                "The request id is all zero, which the wire reserves for a refusal of the whole "
                "connection. Leave request_id out or use frame.new_request_id()",
                operation="request",
                target=self._address,
                write_outcome="not_applied",
            )
        if rid in self._pending:
            raise errors.InvalidArgumentError(
                "A request with this id is already in flight on this connection. Ids must be "
                "unique among the requests waiting for a reply; send again only after it ended",
                operation="request",
                target=self._address,
                write_outcome="not_applied",
            )
        try:
            return frame.encode_header(opcode, rid, len(payload))
        except frame.FrameTooLarge as large:
            raise errors.FrameTooLargeError(
                f"The request is {large.size} bytes, over the {large.limit}-byte frame limit. "
                "Send it as several smaller requests",
                operation="request",
                target=self._address,
                write_outcome="not_applied",
            ) from None

    def _admit(self, entry: _Entry) -> None:
        entry.sent = True
        self._sent += 1
        self._write(entry)

    def _write(self, entry: _Entry) -> None:
        transport = self._transport
        assert transport is not None
        transport.write(entry.header)
        if entry.payload:
            transport.write(entry.payload)

    def _pump(self) -> None:
        """Writes what waits, in order, while a slot is free and the socket takes bytes."""
        while self._queue and not self._blocked and self._sent < self._options.max_in_flight:
            self._admit(self._queue.popleft())

    def _release(self, entry: _Entry) -> None:
        """Forgets a request: its id, its place and its timer. Safe to call more than once."""
        if entry.released:
            return
        entry.released = True
        if entry.timer is not None:
            entry.timer.cancel()
            entry.timer = None
        if self._pending.get(entry.request_id) is entry:
            del self._pending[entry.request_id]
        if entry.sent:
            entry.sent = False
            self._sent -= 1
        else:
            with_queue = entry in self._queue
            if with_queue:
                self._queue.remove(entry)
        if not self._closed:
            self._pump()

    def _expire(self, entry: _Entry, timeout: float) -> None:
        entry.timer = None
        if entry.reply.done():
            return
        waited = round(timeout * 1000)
        if entry.sent:
            failure = errors.RequestTimeoutError(
                f"No reply from {self._address} within {waited} ms; the server may or may not "
                "have applied it. Send it again under the same request id to find out "
                "(a keyed write is recognised by its id), or read the data back",
                operation="request",
                target=self._address,
                write_outcome="unknown",
            )
        else:
            failure = errors.RequestTimeoutError(
                f"The request waited {waited} ms for a free slot on the connection to "
                f"{self._address} and was never sent, so nothing was applied",
                operation="request",
                target=self._address,
                write_outcome="not_applied",
            )
        entry.reply.set_exception(failure)
        self._release(entry)

    # ---- the socket's callbacks -----------------------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        """Held unread until the key is judged: an untrusted server's bytes are never read."""
        self._transport = cast("asyncio.Transport", transport)
        self._transport.pause_reading()

    def data_received(self, data: bytes) -> None:
        try:
            frames = self._decoder.feed(data)
        except frame.FrameRefusal as refusal:
            self._end(
                errors.ProtocolError(
                    f"The server at {self._address} sent bytes that are not a frame "
                    f"({refusal.detail}); the connection was discarded",
                    operation="request",
                    target=self._address,
                ),
                abort=True,
            )
            return
        for received in frames:
            self._deliver(received)
            if self._closed:
                return

    def _deliver(self, received: frame.Frame) -> None:
        if received.opcode == opcodes.ERROR and received.request_id == bytes(frame.REQUEST_ID_SIZE):
            self._end(self._connection_refusal(_words_of(received.payload)), abort=True)
            return
        if self._ready and not self._answered:
            self._answered = True
            if self._first_reply is not None:
                self._first_reply()
        entry = self._pending.get(received.request_id)
        if entry is None or not entry.sent or entry.reply.done():
            return  # a late reply to a request nobody waits for any more
        if entry.timer is not None:
            entry.timer.cancel()
            entry.timer = None
        entry.reply.set_result(received)
        self._release(entry)
        if (
            self._ready
            and received.opcode == opcodes.ERROR
            and _words_of(received.payload).code == _NOT_AUTHENTICATED_CODE
        ):
            self._end(
                errors.ConnectionFailedError(
                    f"The server at {self._address} revoked the login on this connection "
                    "(NOT_AUTHENTICATED); it was closed. The next request dials again and logs in",
                    operation="request",
                    target=self._address,
                    retryable=True,
                ),
                abort=True,
            )

    def pause_writing(self) -> None:
        """The socket is full: admission stops and the stall timer runs."""
        self._blocked = True
        if self._stall_timer is None and not self._closed:
            self._stall_timer = asyncio.get_running_loop().call_later(
                self._options.write_stall, self._stalled
            )

    def resume_writing(self) -> None:
        """The socket takes bytes again."""
        self._blocked = False
        if self._stall_timer is not None:
            self._stall_timer.cancel()
            self._stall_timer = None
        self._pump()

    def _stalled(self) -> None:
        self._stall_timer = None
        self._end(
            errors.ConnectionFailedError(
                f"The connection to {self._address} took no bytes for "
                f"{round(self._options.write_stall * 1000)} ms while requests waited, so it was "
                "ended and every waiting request refused. The server is not reading or the "
                "network is stalled; send fewer requests at once or lower pool_size",
                operation="request",
                target=self._address,
                retryable=True,
            ),
            abort=True,
        )

    def connection_lost(self, exc: Exception | None) -> None:
        self._gone.set()
        if self._closed:
            return
        if not self._ready:
            detail = f" ({describe(exc)})" if exc is not None else ""
            self._end(
                errors.ConnectionFailedError(
                    f"The server at {self._address} closed the connection during the login "
                    f"without a word{detail}. It may be refusing connections from this host past "
                    "its limit (HOARDDB_TCP_MAX_CONNS_PER_IP); close other clients or raise the "
                    "limit",
                    operation="connect",
                    target=self._address,
                    retryable=True,
                ),
                abort=True,
            )
            return
        why = describe(exc) if exc is not None else "the server closed it"
        self._end(
            errors.ConnectionFailedError(
                f"The connection to {self._address} ended ({why}). Requests in flight may or may "
                "not have been applied",
                operation="request",
                target=self._address,
                retryable=True,
            ),
            abort=True,
        )

    # ---- ending ---------------------------------------------------------------------------------

    def _cap_refusal(self, server_words: str) -> TooManyConnectionsError:
        said = server_words.removesuffix("; retry shortly").rstrip(". ")
        return TooManyConnectionsError(
            f"{self._address} refused this connection (too many connections from this host): "
            f"{said}. {TOO_MANY_CONNECTIONS_FIX}",
            operation="connect",
            target=self._address,
            wire_code=_CAP_CODE,
            retryable=True,
        )

    def _connection_refusal(self, words: _Words) -> errors.HoardDBError:
        if words.code == _CAP_CODE:
            return self._cap_refusal(words.message)
        return errors.ConnectionFailedError(
            f"The server at {self._address} ended the connection: "
            f"{words.message or 'no reason given'}",
            operation="request",
            target=self._address,
            wire_code=words.code,
            retryable=True,
        )

    @staticmethod
    def _unsent(reason: errors.HoardDBError) -> errors.HoardDBError:
        refused = copy.copy(reason)
        refused.write_outcome = "not_applied"
        return refused

    def close(self) -> None:
        """Ends the connection: what is in flight is refused as unknown, what waits as not sent.
        Safe to call more than once."""
        self._end(None, abort=False)

    async def wait_closed(self, seconds: float) -> None:
        """Waits until the transport has released its socket, after ``close``. A peer that does
        not answer the TLS shutdown is not waited for past ``seconds``: the transport is aborted."""
        if self._transport is None or self._gone.is_set():
            return
        try:
            async with asyncio.timeout(seconds):
                await self._gone.wait()
        except TimeoutError:
            self._transport.abort()
            await self._gone.wait()

    def retire(self, reason: errors.HoardDBError) -> None:
        """Ends the connection because its member left the cluster, with ``reason`` as the error
        of every request in flight (the request was sent, so its outcome is not known) and a
        not-sent copy of it for every request still waiting. The client is not closed, so none of
        them is told that it is. Safe to call twice."""
        self._end(reason, abort=False)

    def on_close(self, listener: Callable[[BaseException | None], None]) -> None:
        """Calls ``listener`` once when the connection ends, with the reason, or None when the
        caller closed it; at once if it has ended already."""
        if self._closed:
            listener(self._reason)
        else:
            self._listeners.append(listener)

    def _end(self, reason: errors.HoardDBError | None, *, abort: bool) -> None:
        if self._closed:
            return
        self._closed = True
        self._reason = reason
        if self._stall_timer is not None:
            self._stall_timer.cancel()
            self._stall_timer = None
        sent_error: errors.HoardDBError
        if reason is None:
            sent_error = errors.ClientClosedError(
                f"The connection to {self._address} was closed with the request in flight",
                operation="request",
                target=self._address,
            )
        else:
            sent_error = reason
        sent_error.write_outcome = "unknown"
        unsent_error = self._unsent(sent_error)
        for entry in list(self._pending.values()):
            if entry.timer is not None:
                entry.timer.cancel()
                entry.timer = None
            if not entry.reply.done():
                entry.reply.set_exception(sent_error if entry.sent else unsent_error)
            entry.released = True
            entry.sent = False
        self._pending.clear()
        self._queue.clear()
        self._sent = 0
        transport = self._transport
        if transport is not None:
            if abort or transport.get_write_buffer_size() > 0:
                transport.abort()
            else:
                transport.close()
        listeners, self._listeners = self._listeners, []
        for listener in listeners:
            listener(reason)
