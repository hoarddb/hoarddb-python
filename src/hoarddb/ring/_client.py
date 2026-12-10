# SPDX-License-Identifier: Apache-2.0
"""The client of a ring: one authenticated connection (the pool of a later unit replaces it),
describe, the header cache, the single keyed call path, and the admin methods, whose encoding and
replies live in ``_admin_call``, ``_admin`` and ``_users``.

The Go driver's Client, DescribeBucket and callKeyed are the reference. No per-bucket cost beyond
the header cache entry; no per-bucket metric; nothing here walks the cache. A call runs on the
caller's event loop and is safe to share between any number of tasks of it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import ipaddress
import os
import random
import re
import warnings
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal, cast

from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb._core.uri import HostPort
from hoarddb._deadline import Deadline
from hoarddb._trust import fingerprint as fingerprints
from hoarddb.options import TlsOptions
from hoarddb.ring import _admin_call
from hoarddb.ring._admin import (
    RingAlterChange,
    RingBucketPage,
    RingDatabaseAlter,
    RingDatabaseDescription,
    RingDatabaseInfo,
    RingDatabasePage,
    RingDatabaseSync,
    RingFieldDecl,
    RingMembershipResult,
    RingNodeDescription,
    RingPageRequest,
    RingSeedingAction,
    RingSeedingPage,
    RingSeedingQuery,
    RingUpgradeReport,
)
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._canonical import check_bucket_name
from hoarddb.ring._connection import RingConnection, RingConnectionOptions, not_sent
from hoarddb.ring._constants import OPCODE, WORDS
from hoarddb.ring._describe import RingBucketInfo, decode_describe_bucket, encode_describe_bucket
from hoarddb.ring._errors import ring_error_from_frame
from hoarddb.ring._get_many_call import GetManyKey, GetManyResult, get_many_call
from hoarddb.ring._header_cache import HeaderCache

if TYPE_CHECKING:
    from hoarddb.ring._batch import RingBatch

from hoarddb.ring._keyed import CLAIM, RingKeyedRequest
from hoarddb.ring._login import LoginOptions, RingLogin
from hoarddb.ring._members import dial_address
from hoarddb.ring._outcome import (
    OutcomeTrail,
    UnknownOutcomeError,
    fold_admin_trail,
    settle_write_unavailable,
)
from hoarddb.ring._plan import GET_MANY_SPLIT_MIN, PlanKey, plan_frames
from hoarddb.ring._pool import (
    DEFAULT_POOL_SIZE,
    DEFAULT_REQUEST_TIMEOUT,
    MEMBER_DIAL_TIMEOUT,
    MemberPool,
    MemberPoolOptions,
    PoolContext,
)
from hoarddb.ring._repeat import (
    admin_repeats,
    admin_writes,
    backoff_delay_ms,
    keyed_repeat_kind,
    passing_refusal,
)
from hoarddb.ring._route import (
    copies_of,
    ended_after_send,
    last_dial_error,
    member_ids,
    never_left,
)
from hoarddb.ring._slot import ring_slot
from hoarddb.ring._topology import (
    RingTopology,
    decode_ring_topology,
    encode_ring_topology_request,
)
from hoarddb.ring._users import (
    RingUserChange,
    RingUserDescription,
    RingUserGrant,
    RingUserList,
    RingUserResult,
)
from hoarddb.ring._view import RingView, not_older
from hoarddb.ring._watch import (
    DEAD_REDIAL_EVERY,
    TOPOLOGY_POLL_EVERY,
    Background,
    BackgroundOptions,
    stale_view,
)

__all__ = ["DEFAULT_REQUEST_TIMEOUT", "CallOptions", "RingClient", "RingClientOptions"]

_RING_REPLY: Final = OPCODE["OpRingReply"]
_RING_KEYED: Final = OPCODE["OpRingKeyed"]
_RING_ADMIN: Final = OPCODE["OpRingAdmin"]
_RING_TOPOLOGY: Final = OPCODE["OpRingTopology"]
_ADMIN_SYNC_DATABASE: Final = WORDS["admin_command"]["AdminSyncDatabase"]

_Waited = Literal["elapsed", "deadline", "closed"]

# How long after a failed fetch of the view the next call that could be routed asks again, in
# seconds.
VIEW_RETRY_EVERY: Final = 5.0


class MemberNotPinnedWarning(UserWarning):
    """A cluster member's certificate is not pinned, so requests for its documents go through
    another node."""


@dataclass(frozen=True, slots=True)
class RingClientOptions:
    """What a client needs to dial and how it retries."""

    connection: RingConnectionOptions
    # Every keyed frame goes out at most once: a refusal a later send could follow is returned as
    # it came.
    no_resend: bool = False
    # The bound of a call whose caller gave none, in seconds.
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    # A source in [0, 1) for the wait between sends, replaceable so a test needs no real wait.
    backoff_random: Callable[[], float] = field(default=random.random)
    # How many connections the client may keep to each member; 8 when 0. Connections open as the
    # load needs them.
    pool_size: int = 0
    # How often a member this client cannot reach is dialled again, in seconds.
    redial_every: float = DEAD_REDIAL_EVERY
    # How often the view of the cluster is asked for, in seconds.
    poll_every: float = TOPOLOGY_POLL_EVERY
    # The fewest keys a get-many holds before it is split by owner.
    get_many_split_min: int = GET_MANY_SPLIT_MIN


@dataclass(frozen=True, slots=True)
class CallOptions:
    """What one call may carry beyond its request. Cancelling the task ends the call."""

    # The request id; a fresh one when absent. Retry a write whose outcome you do not know under
    # the id it had.
    request_id: bytes | None = None
    # Bounds the owner's wait for write concern, in milliseconds; 0 means no deadline.
    write_deadline_ms: int = 0
    # How long the whole call may take, sends and waits between them, in seconds.
    timeout: float | None = None


def _ended_by_caller(error: object, request: RingKeyedRequest) -> bool:
    """Whether ``error`` is the end of a send by the caller's own deadline, which leaves an
    earlier refusal the honest answer."""
    if not isinstance(error, errors.RequestTimeoutError):
        return False
    # Not sent at all, or a read, which has no effect to be unsure of. A write cut off after it
    # was sent may have been applied.
    return error.write_outcome == "not_applied" or request.read is not None


def _end_keyed_answer(
    error: BaseException, request: RingKeyedRequest, request_id: bytes, trail: OutcomeTrail
) -> BaseException:
    """The failure a keyed call hands back. A write that ends on the server's answered UNAVAILABLE
    comes back by what its sends said (settle_write_unavailable); anything else as it is."""
    if request.read is not None:
        return error
    return cast("BaseException", settle_write_unavailable(error, request_id, trail))


def _reroute_on_stale(request: RingKeyedRequest) -> bool:
    """Whether ``request`` is sent once more, by a fresh view, after a refusal that says the view is
    old: only a claim, the one keyed request a non-owner refuses instead of forwarding."""
    return request.read is None and request.write is not None and request.write.klass == CLAIM


class RingClient:
    """A client of one ring node."""

    @classmethod
    async def dial(
        cls,
        *,
        address: str = "localhost:7433",
        user: str = "admin",
        password: str | None,
        fingerprint: str | None = None,
        insecure_reason: str | None = None,
        known_servers_path: str | os.PathLike[str] | None = None,
        use_known_servers: bool = True,
        client_name: str | None = None,
        no_resend: bool = False,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        pool_size: int = 0,
        dial_timeout: float = 10.0,
    ) -> RingClient:
        """Connects to the cluster at ``address`` and logs in: the way a program opens a client. It
        pins the server's key to ``fingerprint`` (``SHA256:...``, as the server logs it at start)
        or to what ``~/.hoarddb/known_servers`` holds before it sends a byte of the login, and
        refuses a server it cannot check. ``insecure_reason`` turns the check off, with the reason
        written down, for a throwaway server on this machine only. ``no_resend`` sends every keyed
        frame at most once. ``pool_size`` is the connections kept to each member (8 when 0).
        ``request_timeout`` bounds a call whose caller gave no ``CallOptions(timeout=...)``, in
        seconds."""
        if not password:
            raise errors.ConfigError(
                "dial was given no password. Pass the account's password, for example "
                'password=os.environ.get("HOARDDB_ROOT_PASSWORD"), and set that variable to the '
                "one the server was started with",
                code="INVALID_OPTIONS",
                operation="connect",
            )
        split = _split_address(address)
        if split is None:
            raise errors.ConfigError(
                f'the address "{address}" is not host:port. Write it as localhost:7433, or '
                "[::1]:7433 for an IPv6 address",
                code="INVALID_OPTIONS",
                operation="connect",
            )
        pin: str | None = None
        if fingerprint:
            try:
                pin = fingerprints.canonicalise(fingerprint)
            except fingerprints.FingerprintError as bad:
                raise errors.ConfigError(
                    str(bad), code="INVALID_OPTIONS", operation="connect"
                ) from None
        connection = RingConnectionOptions(
            host=HostPort(*split),
            login=RingLogin(
                LoginOptions(username=user, password=password, client_name=client_name)
            ),
            tls=TlsOptions(
                known_servers_path=known_servers_path,
                use_known_servers=use_known_servers,
                insecure_reason=insecure_reason,
            ),
            pin=pin,
            dial_timeout=dial_timeout,
        )
        return await cls.connect(
            RingClientOptions(
                connection=connection,
                no_resend=no_resend,
                request_timeout=request_timeout,
                pool_size=pool_size,
            )
        )

    @classmethod
    async def connect(cls, options: RingClientOptions) -> RingClient:
        """Internal: dials, judges the key and logs in from options already built, as ``dial``
        does for a program. The returned client is trusted and authenticated, or this raises."""
        pool_size = _resolve_pool_size(options.pool_size)
        return cls(await RingConnection.dial(options.connection), options, pool_size)

    def __init__(
        self, connection: RingConnection, options: RingClientOptions, pool_size: int
    ) -> None:
        self._options = options
        self._pool_size = pool_size
        self._context = PoolContext()
        self._pools: dict[str, MemberPool] = {}
        self._headers = HeaderCache()
        self._closing = asyncio.Event()
        self._request_timeout = options.request_timeout
        self._random = options.backoff_random
        self.no_resend = options.no_resend
        self.get_many_split_min = options.get_many_split_min
        self._home = self.pool_for(connection.address)
        self._home.adopt(connection)
        self._view: RingView | None = None
        self._view_fetch: asyncio.Task[RingView | None] | None = None
        self._view_retry_at = 0.0
        self._untrusted_warned = False
        self._background = Background(
            BackgroundOptions(
                redial_every=options.redial_every,
                poll_every=options.poll_every,
                redial=self._redial_unreachable,
                poll=self._poll_view,
            )
        )

    @property
    def view(self) -> RingView | None:
        """The view of the cluster the client holds, or None until a call that routes fetched one.
        Internal."""
        return self._view

    @property
    def background(self) -> Background:
        """The background task: redials unreachable members and polls the view. It starts with the
        first view. Internal."""
        return self._background

    async def topology(
        self, have: RingTopology | None = None, call: CallOptions | None = None
    ) -> RingTopology:
        """Asks the cluster for its view: the members, the ranking of every slot and the databases
        this session may see. Pass the view you hold to learn whether it is still current: the node
        then answers with the numbers alone and the same object comes back. Any authenticated
        session may call it. A view you fetched is yours and is never changed under you."""
        return await self.topology_at(self._home, have, self.deadline_of(call))

    async def topology_at(
        self, pool: MemberPool, have: RingTopology | None, deadline: Deadline
    ) -> RingTopology:
        """Topology asked of the node ``pool`` connects to: the poll asks another member when the
        dialled node cannot be reached. Internal."""
        request_id = self.next_request_id()
        body = encode_ring_topology_request(
            *((0, 0) if have is None else (have.epoch, have.state_seq))
        )
        payload = await self._roundtrip(
            _RING_TOPOLOGY, body, request_id, False, "topology", deadline, pool
        )
        reply = decode_ring_topology(payload)
        if not reply.unchanged:
            return reply
        if have is None:
            raise errors.ProtocolError(
                f"the server at {pool.address} answered unchanged to a topology request that held "
                "nothing. Check that the server is a hoarddb server of this version",
                operation="topology",
                target=pool.address,
            )
        return have

    def hold_view(self, topology: RingTopology) -> None:
        """Makes ``topology`` the view the client holds, unless it is older than the one held. A
        member that is new gets a pool and nothing is dialled: a member's first connection opens
        when the first request is routed to it. The pool of a member that left is retired and
        forgotten, except the pool the client was dialled at: every call that is not routed goes
        out on that one whatever the view says. The first view starts the background task.

        Two callers may reach it now: the background poll and the one a claim refused NOT_OWNER
        waits for before it is sent again. Comparing the views and storing the newer one is one
        step on the event loop, because nothing here awaits between the comparison and the store,
        so an older view is never stored last and a pool is retired once. Keep it that way: an
        await added between the comparison and the store would let the older view win.
        Internal."""
        if self._closing.is_set():
            return  # a closed client starts no background work
        held = self._view
        if held is not None and not not_older(topology, held.topology):
            return
        pools: dict[str, MemberPool] = {}
        for member in topology.members:
            address = dial_address(member)
            if address != "":
                pools[member.id] = self.pool_for(address)
        self._view = RingView(topology, pools)
        self._background.start()
        if held is None:
            return
        kept = {self._home, *pools.values()}
        for member_id, pool in held.pools.items():
            if pool in kept:
                continue
            del self._pools[canonical_address(pool.address)]
            pool.retire(member_id)

    def usable(self, view: RingView, member: str) -> bool:
        """Whether a request may be sent to ``member`` now: its pool is reachable. The dialled node
        is "". Internal."""
        pool = self._home if member == "" else view.pools.get(member)
        if pool is None:
            return False
        if pool.status == "untrusted" and member != "" and not self._untrusted_warned:
            self._untrusted_warned = True
            warnings.warn(
                MemberNotPinnedWarning(
                    "a cluster member's certificate is not pinned, so requests for its documents "
                    f"go through another node (member {member}, address {pool.address}). Add its "
                    "fingerprint to the fingerprints option"
                ),
                stacklevel=2,
            )
        return pool.status == "reachable"

    async def routing_view(self) -> RingView | None:
        """The view the client routes with. The first call that could be routed fetches it from the
        dialled node (one request, shared by the calls that arrive while it is in flight), opening
        no connection to any other member; a fetch that fails is not tried again for 5 seconds, and
        the calls go to the dialled node meanwhile. None when there is none. Internal."""
        if self._view is not None:
            return self._view
        fetch = self._view_fetch
        if fetch is None:
            if asyncio.get_running_loop().time() < self._view_retry_at:
                return None
            fetch = asyncio.ensure_future(self._fetch_view())
            self._view_fetch = fetch
            fetch.add_done_callback(self._fetch_done)
        # The fetch is shared: a caller that is cancelled leaves it to the others (close ends it).
        return await asyncio.shield(fetch)

    def _fetch_done(self, fetch: asyncio.Task[RingView | None]) -> None:
        if self._view_fetch is fetch:
            self._view_fetch = None

    async def _fetch_view(self) -> RingView | None:
        try:
            topology = await self.topology_at(self._home, None, Deadline(MEMBER_DIAL_TIMEOUT))
        except Exception:
            # Nothing is routed by a view this client does not have: the dialled node forwards, as
            # it did before the driver routed.
            self._view_retry_at = asyncio.get_running_loop().time() + VIEW_RETRY_EVERY
            return None
        self.hold_view(topology)
        return self._view

    async def _lone_pool(
        self, bucket: RingBucket, encoded_id: bytes, avoid: MemberPool | None
    ) -> MemberPool | None:
        """The pool a lone keyed call goes to: the first of the first RF names of its slot that the
        cluster does not mark down and this client can use, else the dialled node, else any usable
        member. The pool ``avoid`` is not used (the first send of this call just failed on it).
        None when no member can be used. With no view, or a bucket the view does not list, the
        dialled node."""
        view = await self.routing_view()
        if view is None:
            return self._home
        rf = next((row.rf for row in view.topology.databases if row.name == bucket.database), None)
        key = PlanKey(
            index=0,
            copies=copies_of(view, rf, ring_slot(bucket.database, bucket.name, encoded_id)),
            local=False,
        )

        def pool_of(member: str) -> MemberPool | None:
            return self._home if member == "" else view.pools.get(member)

        plan = plan_frames(
            [key],
            1,
            lambda member: (
                self.usable(view, member) and (avoid is None or pool_of(member) is not avoid)
            ),
            member_ids(view),
        )
        return None if not plan.frames else pool_of(plan.frames[0].member)

    async def call_at(
        self,
        pool: MemberPool,
        opcode: int,
        payload: bytes,
        request_id: bytes,
        operation: str,
        deadline: Deadline,
        *,
        write: bool = False,
    ) -> bytes:
        """One request sent on ``pool`` and the payload of its reply, under ``request_id``. It is
        read by default; ``write`` says the opcode carries writes, so a refusal is read as one.
        Internal."""
        return await self._roundtrip(opcode, payload, request_id, write, operation, deadline, pool)

    def wake_refresh(self) -> None:
        """Asks the background task to fetch the view now: a refusal said it is old. It never
        blocks. Internal."""
        self._background.wake()

    @property
    def home_pool(self) -> MemberPool:
        """The pool of the member the client was dialled at. Internal."""
        return self._home

    def pool_for(self, address: str) -> MemberPool:
        """The pool for ``address`` (``host:port``), made on the first use and kept, so a client
        holds one set of connections per member and not one per call. Pools are kept by canonical
        address, so two spellings of one host and port share a pool; a name and an IP address are
        never equal. A pool makes no connection until a request is sent to it. Internal."""
        key = canonical_address(address)
        held = self._pools.get(key)
        if held is not None:
            return held
        pool = MemberPool(
            MemberPoolOptions(
                address=address,
                size=self._pool_size,
                dial=lambda: self._dial_member(address),
                context=self._context,
                request_timeout=self._request_timeout,
                random=self._random,
            )
        )
        self._pools[key] = pool
        return pool

    async def create_database(
        self,
        name: str,
        *,
        rf: int | None = None,
        if_not_exists: bool = False,
        call: CallOptions | None = None,
    ) -> RingDatabaseInfo | None:
        """Creates database ``name``. A database that exists is a CONFLICT refusal, or ``None`` with
        ``if_not_exists``. ``rf`` is the replication factor, left to the server (which means 1)
        when absent. A refusal that a later send may follow is sent again under the one request id
        until an answer or the call's deadline; a create refused with ``not_applied`` on every
        send comes back as that refusal, and an ``UNAVAILABLE`` (or ``STOPPING``) after a word that
        claims more leaves the create's ``write_outcome`` ``"unknown"``."""
        return await _admin_call.create_database(
            self, name, rf=rf, if_not_exists=if_not_exists, call=call
        )

    async def create_database_with_storage(
        self, name: str, rf: int, storage: str, call: CallOptions | None = None
    ) -> RingDatabaseInfo | None:
        """``create_database`` with the storage word the server keeps: ``disk`` or ``memory`` (""
        means disk)."""
        return await _admin_call.create_database_with_storage(self, name, rf, storage, call)

    async def create_database_buffered(
        self, name: str, rf: int, storage: str, call: CallOptions | None = None
    ) -> RingDatabaseInfo | None:
        """Creates a buffered database: it keeps one copy and answers a write before its log entry
        is fsynced, so a power cut can lose the last moments of writes. ``sync_database`` makes
        everything acknowledged so far durable and ``alter_database_durable`` turns the mode off.
        The server refuses a buffered database with ``rf`` above 1."""
        return await _admin_call.create_database_buffered(self, name, rf, storage, call)

    async def create_bucket(
        self,
        database: str,
        name: str,
        fields: Sequence[RingFieldDecl],
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        """Declares bucket ``name`` in ``database`` with ``fields``, and keeps its header so the
        first call on it needs no describe. Repeating a create with the same fields returns the
        existing bucket; the same name with other fields is a BUCKET_EXISTS refusal. A refusal that
        a later send may follow is sent again under the one request id until an answer or the
        call's deadline; a create refused with ``not_applied`` on every send comes back as that
        refusal, and an ``UNAVAILABLE`` (or ``STOPPING``) after a word that claims more leaves the
        create's ``write_outcome`` ``"unknown"``."""
        return await _admin_call.create_bucket(self, database, name, fields, call=call)

    async def create_bucket_expiring(
        self,
        database: str,
        name: str,
        expire_field: str,
        fields: Sequence[RingFieldDecl],
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        """``create_bucket`` for a bucket that expires: ``expire_field`` names the datetime field
        its documents expire at, and a field's ``expire_path`` makes a fifoStore or lifoStore
        expire its elements at that path."""
        return await _admin_call.create_bucket_expiring(
            self, database, name, expire_field, fields, call
        )

    async def alter_bucket(
        self,
        database: str,
        name: str,
        change: RingAlterChange,
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        """Adds and drops fields of bucket ``name`` in ``database`` and returns the declaration in
        force afterwards, which it also keeps as the bucket's header. Adding a field rewrites no
        document; a dropped field's values are deleted in the background and read as unset at once.
        A field's type never changes (INVALID_ARGUMENT). Sent once."""
        return await _admin_call.alter_bucket(self, database, name, change, call)

    async def drop_bucket(
        self, database: str, name: str, confirm: str, call: CallOptions | None = None
    ) -> None:
        """Drops bucket ``name`` of ``database`` and its documents, and forgets the bucket's
        header. It returns as soon as the bucket is dropping: its documents are deleted in the
        background, and the name is free to create again when that is done. ``confirm`` is the name
        again, typed by the caller: a confirm that is empty or is not the name byte for byte is
        refused before anything is sent."""
        await _admin_call.drop_bucket(self, database, name, confirm, call=call)

    async def drop_bucket_expecting(
        self,
        database: str,
        name: str,
        confirm: str,
        expect: int,
        call: CallOptions | None = None,
    ) -> None:
        """``drop_bucket`` for a caller that holds the id of the bucket it means: if the name now
        carries another id, because the bucket was dropped and created again, nothing is dropped
        and the call is refused."""
        await _admin_call.drop_bucket_expecting(self, database, name, confirm, expect, call)

    async def show_buckets(
        self,
        database: str,
        page: RingPageRequest | None = None,
        call: CallOptions | None = None,
    ) -> RingBucketPage:
        """Lists one page of the buckets of ``database`` in name-slot order. A page can hold fewer
        buckets than the limit; keep asking with the returned cursor while ``more`` is true."""
        return await _admin_call.show_buckets(self, database, page, call)

    async def show_databases(
        self, page: RingPageRequest | None = None, call: CallOptions | None = None
    ) -> RingDatabasePage:
        """Lists one page of the databases this session may see, by name. A session with no role
        on any database gets an empty page and no error. Keep asking with the returned cursor while
        ``more`` is true."""
        return await _admin_call.show_databases(self, page, call)

    async def sync_database(
        self, database: str, call: CallOptions | None = None
    ) -> RingDatabaseSync:
        """Makes every write acknowledged to ``database`` so far durable on every member, and
        answers how many members confirmed. A member that is silent or behind is asked again until
        the call's deadline; a member whose log failed an fsync refuses until it restarts, and its
        refusal comes back at once. A call with no timeout waits the server's 30 s per member on top
        of the request timeout."""
        return await _admin_call.sync_database(self, database, call)

    async def alter_database_durable(
        self, database: str, call: CallOptions | None = None
    ) -> RingDatabaseSync:
        """Makes a buffered database durable. The server syncs every member's log before it
        answers, even when the database is already durable; an UNAVAILABLE refusal means the sync
        did not finish, and the call is safe to run again. It is sent once and never resent."""
        return await _admin_call.alter_database_durable(self, database, call)

    async def alter_database(
        self, database: str, rf: int, call: CallOptions | None = None
    ) -> RingDatabaseAlter:
        """Raises ``database``'s replication factor to ``rf``. The server owns every rule (a
        factor is only raised, it needs enough ranked members, the session needs the
        cluster-manager role) and names the one a request breaks. Sent once and never resent."""
        return await _admin_call.alter_database(self, database, rf, call)

    async def describe_database(
        self,
        database: str,
        page: RingPageRequest | None = None,
        call: CallOptions | None = None,
    ) -> RingDatabaseDescription:
        """Reads a database's id and replication factor and one page of its buckets, paged as
        ``show_buckets`` is. A database that does not exist and one the session has no role on are
        the same PERMISSION_DENIED refusal."""
        return await _admin_call.describe_database(self, database, page, call)

    async def describe_node(self, call: CallOptions | None = None) -> RingNodeDescription:
        """Reads the facts of the node this connection is on: id, build, uptime, its state in the
        cluster, the cluster's size, epoch and leader, the default replication factor, whether it
        is serving, its catch-up state and, when the server can read it, the machine. Any
        authenticated session may ask."""
        return await _admin_call.describe_node(self, call)

    async def seeding_status(
        self, query: RingSeedingQuery | None = None, call: CallOptions | None = None
    ) -> RingSeedingPage:
        """Reads the slot pulls of the node this connection is on: the ones placed, seeding,
        stalled and retired, ordered by database then slot. It needs the cluster-manager role."""
        return await _admin_call.seeding_status(self, query, call)

    async def seeding_retry(
        self, database: str, slot: int, call: CallOptions | None = None
    ) -> RingSeedingAction:
        """Restarts the pull of one slot of a database on the node this connection is on, from a
        fresh cut. A slot with no seeding record is a SEED_NOT_HELD refusal that names the fix."""
        return await _admin_call.seeding_retry(self, database, slot, call)

    async def seeding_forget(
        self, database: str, slot: int, anyway: bool = False, call: CallOptions | None = None
    ) -> RingSeedingAction:
        """Removes the retired record of one slot and keeps its range, so the slot seeds from
        scratch the next time it is in the node's copy set. A record that is not retired is a
        SEED_HELD refusal and nothing changes; no record is SEED_NOT_HELD. ``anyway`` goes ahead
        when no other member has confirmed a copy."""
        return await _admin_call.seeding_forget(self, database, slot, anyway, call)

    async def join(
        self,
        node_id: str,
        addr: str,
        *,
        witness: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        """Registers the running node ``node_id`` at the internode address ``addr`` as a member of
        the cluster this connection is on. ``witness`` asks for a witness and must agree with the
        node's own configuration, which is the truth. A server that wants a key id refuses this and
        names ``join_with_key``."""
        return await _admin_call.join(self, node_id, addr, witness=witness, call=call)

    async def join_with_key(
        self,
        node_id: str,
        addr: str,
        key_id: str,
        *,
        witness: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        """``join`` holding the join to the node key id the operator gives (``status`` shows it as
        "Key id"): the leader refuses a join whose key id is not the one the node at ``addr``
        presents. An empty key id sends no key_id member, which is all a v1.1 server accepts."""
        return await _admin_call.join_with_key(
            self, node_id, addr, key_id, witness=witness, call=call
        )

    async def promote(self, node_id: str, call: CallOptions | None = None) -> RingMembershipResult:
        """Makes member ``node_id`` a voter, if the cluster has a free voter slot. A member that
        already votes is answered with the facts and nothing changes."""
        return await _admin_call.promote(self, node_id, call)

    async def leave(self, node_id: str, call: CallOptions | None = None) -> RingMembershipResult:
        """Starts the orderly departure of member ``node_id`` from the cluster this connection is
        on. The result is the position the start committed at, not the end of the departure."""
        return await _admin_call.leave(self, node_id, call)

    async def remove_node(
        self,
        node_id: str,
        *,
        accept_loss: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        """Removes member ``node_id``, which must be down or dead; a member that is up leaves with
        ``leave``. With ``accept_loss`` the accept_loss member is sent: remove the member even
        though it held the only copy of some pairs, whose documents are then lost."""
        return await _admin_call.remove_node(self, node_id, accept_loss=accept_loss, call=call)

    async def replace_node(
        self, node_id: str, addr: str, call: CallOptions | None = None
    ) -> RingMembershipResult:
        """Puts the machine at the internode address ``addr`` in the place of member ``node_id``,
        which must be down or dead. A server that wants a key id refuses this and names
        ``replace_node_with_key``."""
        return await _admin_call.replace_node(self, node_id, addr, call)

    async def replace_node_with_key(
        self,
        node_id: str,
        addr: str,
        key_id: str,
        *,
        accept_loss: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        """``replace_node`` with the new node's key id (empty sends no key_id member) and, when
        ``accept_loss`` is set, the accept_loss member: replace a member that held the only copy of
        some pairs, whose documents are then lost."""
        return await _admin_call.replace_node_with_key(
            self, node_id, addr, key_id, accept_loss=accept_loss, call=call
        )

    async def upgrade_status(self, call: CallOptions | None = None) -> RingUpgradeReport:
        """Asks the node this connection is on what every member of the cluster can run. It needs
        the cluster-manager role and changes nothing, so it is sent again on a refusal that passes
        by itself."""
        return await _admin_call.upgrade_status(self, call)

    async def finalize(self, to: int, call: CallOptions | None = None) -> RingMembershipResult:
        """Moves the cluster version to ``to``, once every member can run it. It cannot be undone
        and needs the root role. Sent once and never repeated: a lost reply surfaces as an unknown
        outcome, and running the same finalize again is safe."""
        return await _admin_call.finalize(self, to, call)

    async def create_user(
        self,
        name: str,
        password: str,
        roles: Sequence[RingUserGrant],
        expect_drop_seq: int = 0,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        """Creates account ``name`` with ``password`` and ``roles``. The password is derived into
        an Argon2id credential here and never sent. ``expect_drop_seq`` is the ``drop_seq`` of the
        last ``show_users`` or ``describe_user``: the server refuses the create CONFLICT when a
        user was dropped since, so a retry under the same request id never brings back a dropped
        account."""
        return await _admin_call.create_user(self, name, password, roles, expect_drop_seq, call)

    async def alter_user(
        self, name: str, change: RingUserChange, call: CallOptions | None = None
    ) -> RingUserResult:
        """Changes account ``name`` as ``change`` says; a new password is derived here and never
        sent."""
        return await _admin_call.alter_user(self, name, change, call)

    async def drop_user(
        self, name: str, expect_seq: int | None = None, call: CallOptions | None = None
    ) -> RingUserResult:
        """Removes account ``name``. ``expect_seq``, when given, is the revision the caller last
        read. An absent name is a NOT_FOUND refusal."""
        return await _admin_call.drop_user(self, name, expect_seq, call)

    async def grant_role(
        self,
        name: str,
        grant: RingUserGrant,
        expect_seq: int | None = None,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        """Adds ``grant`` to account ``name``; a grant already held succeeds and changes
        nothing."""
        return await _admin_call.grant_role(self, name, grant, expect_seq, call)

    async def revoke_role(
        self,
        name: str,
        grant: RingUserGrant,
        expect_seq: int | None = None,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        """Removes ``grant`` from account ``name``; a grant not held succeeds and changes
        nothing."""
        return await _admin_call.revoke_role(self, name, grant, expect_seq, call)

    async def show_users(self, call: CallOptions | None = None) -> RingUserList:
        """Lists every account with the store's revision and drop fence."""
        return await _admin_call.show_users(self, call)

    async def describe_user(
        self, name: str, call: CallOptions | None = None
    ) -> RingUserDescription:
        """Returns account ``name`` and the store's drop fence; an absent name is a NOT_FOUND
        refusal."""
        return await _admin_call.describe_user(self, name, call)

    @property
    def password_min_length(self) -> int:
        """The shortest new password, in characters, the server accepts (its
        HOARDDB_PASSWORD_MIN_LENGTH), as it reported at login; 0 when it reported none. The server
        never receives a password, only the credential derived from it, so it cannot measure one:
        a caller that takes a new password for ``create_user`` or ``alter_user`` checks it here."""
        connection = self._home.links[0].connection
        return 0 if connection is None else connection.password_min_length

    def bucket(self, database: str, name: str) -> RingBucket:
        """The handle for bucket ``name`` of ``database``. It does nothing until a method is
        called."""
        return RingBucket(self, database, name)

    async def get_many(
        self, keys: Sequence[GetManyKey], call: CallOptions | None = None
    ) -> list[GetManyResult]:
        """Reads the documents of ``keys``, which may name any buckets and databases, and returns
        one result per key in the order of ``keys``."""
        return await get_many_call(self, keys, call)

    def retry_wait(self, failures: int) -> float:
        """The backoff in seconds before the next send after ``failures`` refusals in a row, with
        this client's random source. Internal."""
        return backoff_delay_ms(failures, self._random) / 1000

    async def wait_to_resend(self, delay: float, deadline: Deadline) -> bool:
        """Waits ``delay`` seconds and reports whether the send that follows is to be made: False
        when the call's deadline would pass during the wait, or the client closed, so the answers
        in hand are the result. Internal."""
        return await self._sleep(delay, deadline) == "elapsed"

    def new_batch(self) -> RingBatch:
        """A new, empty batch: queue write operations on handles made with ``bucket.in_(batch)``
        and send them in one call. A frame carries at most 255 operations, so a larger batch is
        cut into frames of 255 and sent together."""
        from hoarddb.ring._batch import RingBatch  # a cycle at import time only

        return RingBatch(self)

    def next_request_id(self) -> bytes:
        """A request id no other request of this client uses. Keep it to retry a write under the
        same id."""
        return frame.new_request_id()

    async def describe_bucket(
        self, database: str, name: str, call: CallOptions | None = None
    ) -> RingBucketInfo:
        """Reads the declaration in force of a bucket and refreshes the cached header."""
        return await self.describe_with(database, name, self.deadline_of(call))

    def close(self) -> None:
        """Ends every connection and every call waiting on one: they settle with
        ClientClosedError. Safe to call twice."""
        self._background.stop()
        if self._view_fetch is not None:
            self._view_fetch.cancel()
        for pool in self._pools.values():
            pool.close()
        self._closing.set()

    async def aclose(self) -> None:
        """``close``, then waits for the tasks it cancelled and for every socket to be released, so
        nothing is left running or open."""
        self.close()
        fetch = self._view_fetch
        await asyncio.gather(
            self._background.astop(),
            *(pool.aclose() for pool in self._pools.values()),
            *([] if fetch is None else [fetch]),
            return_exceptions=True,
        )

    # ---- the surface the bucket handle uses; not part of the public API -------------------------

    def deadline_of(self, call: CallOptions | None) -> Deadline:
        """The one deadline of a call: every send, wait and describe of it shares it. Internal."""
        seconds = call.timeout if call is not None and call.timeout is not None else None
        return Deadline(self._request_timeout if seconds is None else seconds)

    def cached_header(self, database: str, name: str) -> RingBucketInfo | None:
        """Internal."""
        return self._headers.load(database, name)

    def forget_header(self, database: str, name: str) -> None:
        """Internal."""
        self._headers.forget(database, name)

    def keep_header(self, info: RingBucketInfo) -> None:
        """Stores a declaration the server answered as the bucket's header. Internal."""
        self._headers.store(info)

    @property
    def request_timeout(self) -> float:
        """The bound of a call whose caller gave none, in seconds. Internal."""
        return self._request_timeout

    def request_id_of(self, call: CallOptions | None) -> bytes:
        """The request id the caller gave, or a fresh one. Internal."""
        if call is not None and call.request_id is not None:
            return call.request_id
        return self.next_request_id()

    async def admin_send(
        self,
        command: str,
        body: bytes,
        request_id: bytes,
        deadline: Deadline,
        *,
        confirms_logs: bool = False,
    ) -> bytes:
        """Sends one RING_ADMIN command and returns the reply payload. A create is sent again
        under its one request id with the trail of its write_outcome words (Go's
        callRepeatingCreate); a sync_database is sent again unless the refusal says a member's log
        failed an fsync; every other command repeats only if ``admin_repeats`` says so, and the
        rest are sent once. An answered UNAVAILABLE that ends a change is declared unknown, unless
        the command makes the members confirm their logs. Internal."""
        create = _admin_call.is_create(command)
        try:
            if create:
                return await self._roundtrip_create(command, body, request_id, deadline)
            if command == _ADMIN_SYNC_DATABASE:
                return await self._admin_repeating(
                    command, body, request_id, deadline, _admin_call.log_failed_refusal
                )
            if admin_repeats(command):
                return await self._admin_repeating(command, body, request_id, deadline)
            return await self._roundtrip(
                _RING_ADMIN, body, request_id, admin_writes(command), command, deadline
            )
        except Exception as error:
            raise _admin_call.admin_failure(
                error, command, request_id, confirms_logs=confirms_logs
            ) from error

    async def _admin_repeating(
        self,
        command: str,
        body: bytes,
        request_id: bytes,
        deadline: Deadline,
        stop: Callable[[object], bool] | None = None,
    ) -> bytes:
        """One admin command sent again under its one request id while the server refuses it with
        a refusal that passes by itself, until the deadline. A refusal ``stop`` accepts, and every
        refusal with ``no_resend``, ends the loop at once."""
        resends = 0
        while True:
            try:
                return await self._roundtrip(
                    _RING_ADMIN, body, request_id, admin_writes(command), command, deadline
                )
            except Exception as error:
                failure: BaseException = error
            refusal = passing_refusal(failure, "until_deadline")
            if refusal is None or self.no_resend or (stop is not None and stop(failure)):
                raise failure
            resends += 1
            waited = await self._sleep(backoff_delay_ms(resends, self._random) / 1000, deadline)
            if waited == "closed":
                raise self._closed_error(request_id) from failure
            if waited != "elapsed":
                raise failure

    async def describe_with(self, database: str, name: str, deadline: Deadline) -> RingBucketInfo:
        """Describes the bucket under the deadline of a call already in progress, and keeps the
        header. Internal."""
        check_bucket_name(database, name)
        request_id = self.next_request_id()
        payload = await self._roundtrip(
            _RING_ADMIN,
            encode_describe_bucket(database, name),
            request_id,
            False,
            "describe_bucket",
            deadline,
        )
        info = decode_describe_bucket(payload, database, name)
        self._headers.store(info)
        return info

    async def call_keyed(
        self,
        bucket: RingBucket,
        request: RingKeyedRequest,
        request_id: bytes,
        body: bytes,
        trail: OutcomeTrail,
        deadline: Deadline,
    ) -> bytes:
        """Sends one lone keyed request, already encoded as ``body``, under the call's one request
        id, and returns the payload of its reply: one send, sent again while the server refuses it
        with a refusal a later send may follow (repeat.py: NO_QUORUM, LEASE_LAPSED,
        DECL_UNAVAILABLE and STOPPING for any request; UNAVAILABLE for a read, a write that
        applies to the same effect, and any write whose frame says not_applied). A read, and a
        write that repeats to the same effect, are sent again until the caller's deadline; a write
        that would apply again, once for the admission-time refusals and as often as the deadline
        allows after a frame that says nothing was written. Before each new send it waits a random
        time below a limit that starts at 100 ms and doubles to 5 s. Every other refusal, and
        every failure that is not a refusal, is returned at once. A write whose connection ended
        after it was sent is sent once more at once to the same node under the same id
        (_send_keyed), and when that is lost or refused too it fails with the unknown-outcome
        error, which no refusal retry follows; a write that ends on an answered UNAVAILABLE comes
        back by the least certain write_outcome of its sends.

        ``trail`` is the least certain word of every send of this request id, kept by the caller
        so that a call sent again after a header refresh does not forget what an earlier send left
        unknown. When the deadline ends the waiting, the last refusal is returned, not a timeout:
        it names what the node is doing. With ``no_resend`` nothing is sent again. Internal."""
        kind = keyed_repeat_kind(request)
        last_refusal: BaseException | None = None
        resends = 0
        while True:
            try:
                return await self._send_keyed(bucket, request, request_id, body, deadline)
            except Exception as error:
                failure = error
            if stale_view(failure):
                self.wake_refresh()
            refusal = passing_refusal(failure, kind)
            if request.read is None:
                trail.note_answered(failure)
            # A write that applies again is sent once more after an admission refusal, and as
            # often as the deadline allows after a frame that says nothing was written.
            after_not_applied = refusal is not None and (
                refusal.code == "STOPPING"
                or (refusal.code == "UNAVAILABLE" and refusal.write_outcome == "not_applied")
            )
            if (
                refusal is None
                or self.no_resend
                or (kind == "once" and resends >= 1 and not after_not_applied)
            ):
                if last_refusal is not None and _ended_by_caller(failure, request):
                    raise _end_keyed_answer(last_refusal, request, request_id, trail)
                raise _end_keyed_answer(failure, request, request_id, trail)
            last_refusal = failure
            # The cluster is electing an owner for the slot: the view may be about to change.
            if refusal.code == "LEASE_LAPSED":
                self.wake_refresh()
            resends += 1
            waited = await self._sleep(backoff_delay_ms(resends, self._random) / 1000, deadline)
            if waited == "closed":
                raise self._closed_error(request_id)
            if waited != "elapsed":
                raise _end_keyed_answer(failure, request, request_id, trail)

    # ---- private --------------------------------------------------------------------------------

    async def _send_keyed(
        self,
        bucket: RingBucket,
        request: RingKeyedRequest,
        request_id: bytes,
        body: bytes,
        deadline: Deadline,
    ) -> bytes:
        """One attempt of a lone keyed request: a send to the member the view names, and at most
        one more, in four cases only:

        - no byte of the first send left this process (the member could not be dialled, was
          retired, or its connection closed before the frame was written). Nothing can have been
          applied, so a read and a write alike go to the next member of the plan. The caller's own
          deadline, and a frame over the size limit, are returned: a second send would end the
          same way.
        - the connection ended after the request may have left, and it is a read: sent once more
          the same way (not with no_resend, whose contract is one frame per request).
        - the connection ended after the request may have left, and it is a write (C2): sent once
          more at once, under the same request id, to the same node, while the call is alive and
          not with no_resend. The owner keeps the last request ids it applied, so the resend is
          applied at most once. It never goes to another copy: whether a copy that becomes owner
          holds that window is not something the driver can know.
        - the request is a claim, and the node refused it NOT_OWNER or STALE_EPOCH. Nothing was
          written, and a node that does not own the slot never forwards a claim (every other keyed
          request it forwards), so a claim routed by an old view, such as one taken before its
          database was created, could not succeed until the background refresh ran. The view is
          fetched at once and the claim sent once more, under the same request id, to the owner the
          view now names. A second refusal is returned as it came. Not with no_resend.

        When the resend cannot be made, or is lost too, the write's outcome is unknown and the
        error says so and names the id to retry with. Whatever the resend got, a refusal included,
        is not an answer: "nothing was written" is true of the resend only, and the first send may
        have been applied. Every refusal of a first send is returned as it came. A caller that
        cancels the task ends the call where it stands: nothing is sent after it."""
        write = request.read is None
        target = request.write if request.read is None else request.read
        assert target is not None  # a keyed request carries exactly one of a write and a read
        failed_pool: MemberPool | None = None
        # The pool and the failure of the first send of a write whose outcome is unknown.
        lost: tuple[MemberPool, Exception] | None = None
        send = 0
        while True:
            send += 1
            pool = await self._lone_pool(bucket, target.encoded_id, failed_pool)
            if lost is not None and pool is not lost[0]:
                raise UnknownOutcomeError(lost[1], request_id)
            if pool is None:
                reason = last_dial_error(self._home)
                raise not_sent(
                    errors.ConnectionFailedError(
                        f"no node of the cluster could be reached for {bucket.where}"
                        f"{'' if reason is None else f': {reason}'}. Check that the servers are "
                        "running and that this host can reach the addresses they publish",
                        operation="keyed",
                        target=self._home.address,
                    )
                )
            try:
                return await self._roundtrip(
                    _RING_KEYED,
                    body,
                    request_id,
                    write,
                    f"keyed request for {bucket.where}",
                    deadline,
                    pool,
                )
            except Exception as error:
                if (
                    send == 1
                    and stale_view(error)
                    and _reroute_on_stale(request)
                    and not self.no_resend
                    and not deadline.expired()
                ):
                    # The node refused before the claim took effect, and a non-owner never
                    # forwards a claim, so only a fresh view gets it to its owner: fetch it now
                    # and send once more.
                    await self._poll_view(deadline.within(MEMBER_DIAL_TIMEOUT))
                    continue
                if lost is not None:
                    raise UnknownOutcomeError(error, request_id) from error
                ended = ended_after_send(error)
                if send == 1 and (
                    never_left(error) or (ended and not write and not self.no_resend)
                ):
                    failed_pool = pool
                elif (
                    send == 1 and ended and write and not self.no_resend and not deadline.expired()
                ):
                    lost = (pool, error)
                elif ended and write:
                    raise UnknownOutcomeError(error, request_id) from error
                else:
                    raise

    async def _roundtrip(
        self,
        opcode: int,
        payload: bytes,
        request_id: bytes,
        write: bool,
        operation: str,
        deadline: Deadline,
        pool: MemberPool | None = None,
    ) -> bytes:
        remaining = deadline.remaining()
        address = (pool or self._home).address
        if remaining is not None and remaining <= 0:
            raise errors.RequestTimeoutError(
                f"the call to {address} had no time left before it could be sent "
                f"({round((deadline.seconds or 0) * 1000)} ms). Nothing was sent",
                operation=operation,
                target=address,
                request_id=request_id.hex(),
                write_outcome="not_applied",
            )
        reply = await (pool or self._home).roundtrip(opcode, payload, request_id, timeout=remaining)
        if reply.opcode == _RING_REPLY:
            return reply.payload
        if reply.opcode == opcodes.ERROR:
            raise ring_error_from_frame(
                reply.payload,
                operation=operation,
                target=address,
                request_id=request_id.hex(),
                write=write,
            )
        raise errors.ProtocolError(
            f"the server at {address} answered {operation} with opcode 0x{reply.opcode:x}, which "
            "is not a ring reply. Check that the server is a hoarddb server of this version",
            operation=operation,
            target=address,
            request_id=request_id.hex(),
        )

    async def _roundtrip_create(
        self, command: str, payload: bytes, request_id: bytes, deadline: Deadline
    ) -> bytes:
        """One create, sent again under its one request id while the server refuses it with a
        refusal a later send may follow (Go's callRepeatingCreate). A create is several writes, so
        the word of the last frame is not the request's: every answered UNAVAILABLE and every
        STOPPING joins the trail, which keeps the least certain word, and the failure the loop ends
        on is folded over it (fold_admin_trail). A create refused with not_applied on every send
        comes back as that refusal; UNAVAILABLE or STOPPING after a word that claims more is
        declared unknown, and a coded refusal such as CONFLICT is the caller's, as it came.
        Internal."""
        trail = OutcomeTrail()
        resends = 0
        while True:
            try:
                return await self._roundtrip(
                    _RING_ADMIN, payload, request_id, True, command, deadline
                )
            except Exception as error:
                failure = error
            trail.note_answered(failure)
            refusal = passing_refusal(failure, "until_deadline")
            if refusal is not None and not self.no_resend:
                resends += 1
                waited = await self._sleep(backoff_delay_ms(resends, self._random) / 1000, deadline)
                # The caller's deadline, or a closed client, ends the loop with the last refusal.
                if waited == "elapsed":
                    continue
            folded = fold_admin_trail(failure, request_id, trail)
            if folded is failure:
                raise failure
            raise cast("BaseException", folded) from failure

    async def _sleep(self, delay: float, deadline: Deadline) -> _Waited:
        """Waits ``delay`` seconds, or until the call's time is up or the client closes. Nothing
        is left running after the wait."""
        left = deadline.remaining()
        limited = left is not None and left <= delay
        wait = delay if left is None else min(delay, left)
        try:
            async with asyncio.timeout(wait):
                await self._closing.wait()
        except TimeoutError:
            return "deadline" if limited else "elapsed"
        return "closed"

    @staticmethod
    def _closed_error(request_id: bytes) -> errors.ClientClosedError:
        return errors.ClientClosedError(
            "The client was closed while a call waited to send again. Connect again to send it",
            operation="keyed",
            request_id=request_id.hex(),
        )

    async def _redial_unreachable(self) -> None:
        """Dials, once each, the members marked dead or capped: the pools of the held view and the
        dialled node's. A dial that succeeds clears the mark. The link's own wait is honoured, so a
        member at its cap is asked every cap hold and not every tick. A member whose key is not
        pinned is left alone: dialling it again cannot succeed until the options change."""
        view = self._view
        for pool in {self._home, *(view.pools.values() if view is not None else ())}:
            if pool.status not in ("dead", "capped"):
                continue
            if self._closing.is_set():
                return
            # The dial recorded what its failure means for the link's next redial and for the
            # member's status, and the next tick tries again.
            with contextlib.suppress(Exception):
                await pool.links[0].dial(Deadline(MEMBER_DIAL_TIMEOUT), False)

    async def _poll_view(self, deadline: Deadline | None = None) -> None:
        """Asks one node for the topology, sending the numbers of the held view so that a node
        whose view matches answers "unchanged" without the table, and holds a view that is not
        older. It asks the dialled node while that is reachable, else the reachable member with the
        smallest id. A failed poll changes nothing: the next one asks again.

        The background loop passes no ``deadline`` and the poll is bounded by the member dial
        timeout alone; the one a claim refused NOT_OWNER waits for before it is sent again is
        bounded by the call's deadline too. Internal."""
        held = self._view
        if held is None:
            return
        pool = self._home
        if pool.status != "reachable":
            # members are sorted by id
            reachable = next(
                (
                    candidate
                    for member in held.topology.members
                    if (candidate := held.pools.get(member.id)) is not None
                    and candidate.status == "reachable"
                ),
                None,
            )
            if reachable is None:
                return
            pool = reachable
        bounded = deadline if deadline is not None else Deadline(MEMBER_DIAL_TIMEOUT)
        # The poll is the only thing that failed: the held view is still the best there is, and
        # the next poll asks again.
        with contextlib.suppress(Exception):
            topology = await self.topology_at(pool, held.topology, bounded)
            if topology is not held.topology:
                self.hold_view(topology)

    async def _dial_member(self, address: str) -> RingConnection:
        """One connection to a member: the options of the first dial with the member's host and
        port, bounded as a growth dial is."""
        parsed = _split_address(address)
        if parsed is None:
            raise errors.ConnectionFailedError(
                f'Could not connect to "{address}": it is not host:port. Check the address the '
                "member published",
                operation="connect",
                target=address,
            )
        connection = self._options.connection
        return await RingConnection.dial(
            dataclasses.replace(
                connection,
                host=HostPort(*parsed),
                dial_timeout=min(connection.dial_timeout, MEMBER_DIAL_TIMEOUT),
            )
        )


def _resolve_pool_size(pool_size: int) -> int:
    """0 is the default of 8; anything but a whole number from 1 up is refused with the fix."""
    if pool_size == 0:
        return DEFAULT_POOL_SIZE
    # The type says int; a caller that passes a float or a bool gets the refusal and not a pool.
    given = cast("object", pool_size)
    if isinstance(given, bool) or not isinstance(given, int) or given < 0:
        raise errors.ConfigError(
            f"pool_size is {pool_size}. Use 0 or leave it out for the default of "
            f"{DEFAULT_POOL_SIZE} connections per member, or a whole number from 1 up",
            code="INVALID_OPTIONS",
            operation="connect",
        )
    return pool_size


_BRACKETED: Final = re.compile(r"^\[([^\]]+)\]:(\d+)$")
_PLAIN: Final = re.compile(r"^([^:\[\]]+):(\d+)$")


def _split_address(address: str) -> tuple[str, int] | None:
    """``host:port`` or ``[v6]:port`` split, or None when it is neither."""
    split = _BRACKETED.match(address) or _PLAIN.match(address)
    if split is None:
        return None
    port = int(split.group(2))
    return (split.group(1), port) if 1 <= port <= 65535 else None


def canonical_address(address: str) -> str:
    """The key of an address in the pools: its canonical form (lower-case host, IPv6 compressed,
    no leading zeros in the port), or the text as given when it has none."""
    split = _split_address(address)
    if split is None:
        return address
    host, port = split
    if address.startswith("["):
        try:
            return f"[{ipaddress.IPv6Address(host).compressed}]:{port}"
        except ValueError:
            return address
    return f"{host.lower()}:{port}"
