# SPDX-License-Identifier: Apache-2.0
"""A server for the ring connection's tests, in the test's own event loop: a real TLS 1.3 listener
with a throwaway identity that runs the login exchange itself (a FakeScramNode holds the account)
and hands every other frame to the test, which answers when it chooses. Frames are handed over one
at a time, so a handler must not wait for a later frame. It counts the application bytes it was
given, which is how a test proves that an untrusted server received nothing at all."""

from __future__ import annotations

import asyncio
import contextlib
import ssl
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import faketls
from fakescram import AUTH, AUTH_PROOF, PASSWORD, FakeScramNode, salt_of, stand_in_derive
from hoarddb._bson import serialize
from hoarddb._core import frame, opcodes
from hoarddb._core.uri import HostPort
from hoarddb.options import TlsOptions
from hoarddb.ring._connection import RingConnection, RingConnectionOptions
from hoarddb.ring._login import LoginOptions, RingLogin

RING_REPLY = 223
USER = "ada"

OnFrame = Callable[[frame.Frame, "FakeConnection"], Awaitable[None] | None]
OnConnect = Callable[["FakeConnection"], None]
# Called for every AUTH frame before the login runs, with the number of this login (from 1); True
# means the test answered it and the login does not run.
OnLogin = Callable[[frame.Frame, "FakeConnection", int], bool]


class FakeConnection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._gate = asyncio.Event()
        self._gate.set()
        self._ended = False
        self.bytes_received = 0
        self.closed = False
        self.login: Any = None  # the login transport of this connection, made on its first frame

    def reply(self, opcode: int, request_id: bytes, payload: bytes = b"") -> None:
        if not self._ended:
            self._writer.write(frame.encode_frame(opcode, request_id, payload))

    def reply_doc(self, opcode: int, request_id: bytes, document: dict[str, Any]) -> None:
        self.reply(opcode, request_id, serialize(document))

    def write_raw(self, data: bytes) -> None:
        """Bytes the codec must never see whole: a hostile length, or half a frame."""
        if not self._ended:
            self._writer.write(data)

    def pause(self) -> None:
        """Stop reading: what the client writes now waits in the kernel, which is how a server that
        is not keeping up looks."""
        self._gate.clear()

    def resume(self) -> None:
        self._gate.set()

    def end(self) -> None:
        """Flush what was written, then close, as the real server does after a refusal."""
        self._ended = True
        self._writer.close()

    def destroy(self) -> None:
        self._writer.transport.abort()

    async def serve(self, on_frame: OnFrame) -> None:
        decoder = frame.FrameDecoder()
        try:
            while True:
                await self._gate.wait()
                data = await self._reader.read(65536)
                if not data:
                    return
                self.bytes_received += len(data)
                for received in decoder.feed(data):
                    outcome = on_frame(received, self)
                    if outcome is not None:
                        await outcome
        except (OSError, ssl.SSLError, frame.FrameRefusal):
            return
        finally:
            self.closed = True
            self._writer.transport.abort()


class FakeServer:
    def __init__(
        self,
        identity: faketls.Identity,
        *,
        on_frame: OnFrame,
        on_connect: OnConnect | None = None,
        alpn: bool = True,
    ) -> None:
        self._on_frame = on_frame
        self._on_connect = on_connect
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.load_cert_chain(str(identity.cert_path), str(identity.key_path))
        if alpn:
            context.set_alpn_protocols(["hoarddb/1"])
        self._context = context
        self.connections: list[FakeConnection] = []
        self.port = 0
        self._server: asyncio.Server | None = None
        self._serving: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._accept, "127.0.0.1", 0, ssl=self._context, ssl_handshake_timeout=5
        )
        self.port = self._server.sockets[0].getsockname()[1]

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        connection = FakeConnection(reader, writer)
        self.connections.append(connection)
        task = asyncio.current_task()
        assert task is not None
        self._serving.add(task)
        try:
            if self._on_connect is not None:
                self._on_connect(connection)
            await connection.serve(self._on_frame)
        finally:
            self._serving.discard(task)

    def total_bytes_received(self) -> int:
        return sum(connection.bytes_received for connection in self.connections)

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
        for connection in self.connections:
            connection.destroy()
        for task in list(self._serving):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(task, 2)
        if self._server is not None:
            await self._server.wait_closed()


@dataclass
class Logins:
    """How many logins began (AUTH frames) on a server, refused ones included."""

    count: int = 0


@dataclass
class Ring:
    server: FakeServer
    node: FakeScramNode
    # the ring frames the server received, in order, with the connection each came on
    seen: list[tuple[frame.Frame, FakeConnection]]
    logins: Logins = field(default_factory=Logins)


async def start_ring_server(
    identity: faketls.Identity,
    servers: list[FakeServer],
    *,
    node: FakeScramNode | None = None,
    answer: bool = False,
    on_frame: OnFrame | None = None,
    on_ring: OnFrame | None = None,
    on_connect: OnConnect | None = None,
    on_login: OnLogin | None = None,
    alpn: bool = True,
) -> Ring:
    """Starts the server and records it in ``servers``, so the test can close it. ``answer`` replies
    to every ring frame at once with the first four bytes of its payload; ``on_ring`` is handed
    every frame after the login, once it is recorded; ``on_frame`` replaces the whole handler,
    login included."""
    account = node or FakeScramNode(USER, PASSWORD, salt_of(1))
    seen: list[tuple[frame.Frame, FakeConnection]] = []
    counted = Logins()

    async def ring_frame(received: frame.Frame, connection: FakeConnection) -> None:
        if received.opcode in (opcodes.AUTH, AUTH_PROOF):
            if received.opcode == opcodes.AUTH:
                counted.count += 1
                if on_login is not None and on_login(received, connection, counted.count):
                    return
            if connection.login is None:
                connection.login = account.connection()
            reply = await connection.login.exchange(received.opcode, received.payload)
            connection.reply(reply.opcode, received.request_id, reply.payload)
            return
        seen.append((received, connection))
        if answer:
            connection.reply(RING_REPLY, received.request_id, received.payload[:4])
        if on_ring is not None:
            outcome = on_ring(received, connection)
            if outcome is not None:
                await outcome

    assert AUTH == opcodes.AUTH
    server = FakeServer(identity, on_frame=on_frame or ring_frame, on_connect=on_connect, alpn=alpn)
    await server.start()
    servers.append(server)
    return Ring(server=server, node=account, seen=seen, logins=counted)


class Harness:
    """What a test needs from the loop it runs on: servers and connections that are closed on the
    way out, and the helpers every test uses."""

    def __init__(self, identity: faketls.Identity) -> None:
        self.identity = identity
        self.servers: list[FakeServer] = []
        self.connections: list[RingConnection] = []

    async def ring(
        self,
        *,
        identity: faketls.Identity | None = None,
        node: FakeScramNode | None = None,
        answer: bool = False,
        on_frame: OnFrame | None = None,
        on_ring: OnFrame | None = None,
        on_connect: OnConnect | None = None,
        on_login: OnLogin | None = None,
        alpn: bool = True,
    ) -> Ring:
        return await start_ring_server(
            identity or self.identity,
            self.servers,
            node=node,
            answer=answer,
            on_frame=on_frame,
            on_ring=on_ring,
            on_connect=on_connect,
            on_login=on_login,
            alpn=alpn,
        )

    def login_for(self, node: FakeScramNode, password: str = PASSWORD) -> RingLogin:
        return RingLogin(
            LoginOptions(username=node.username, password=password, derive_salted=stand_in_derive)
        )

    def options(self, ring: Ring, **overrides: object) -> RingConnectionOptions:
        fields: dict[str, object] = {
            "host": HostPort("127.0.0.1", ring.server.port),
            "login": self.login_for(ring.node),
            "tls": TlsOptions(use_known_servers=False),
            "pin": self.identity.fingerprint,
            "dial_timeout": 5.0,
        }
        fields.update(overrides)
        return RingConnectionOptions(**fields)  # type: ignore[arg-type]

    async def dial(self, ring: Ring, **overrides: object) -> RingConnection:
        connection = await RingConnection.dial(self.options(ring, **overrides))
        self.connections.append(connection)
        return connection

    async def close(self) -> None:
        for connection in self.connections:
            connection.close()
        for server in self.servers:
            await server.close()


@contextlib.asynccontextmanager
async def harness(identity: faketls.Identity) -> AsyncGenerator[Harness]:
    world = Harness(identity)
    try:
        yield world
    finally:
        await world.close()


async def until(condition: Callable[[], bool], what: str, limit: float = 3.0) -> None:
    end = asyncio.get_running_loop().time() + limit
    while not condition():
        if asyncio.get_running_loop().time() > end:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.005)
