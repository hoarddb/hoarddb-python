# SPDX-License-Identifier: Apache-2.0
"""The blocking ring client: the asyncio client with the same calls as plain functions. It is a thin
wrapper, not a second client: one event loop runs on a helper thread of its own, every call hands
the matching coroutine of the asyncio client to that loop and waits for it, and the connections,
pool, routing and retries are the asyncio client's. A client may be shared by any number of threads.

Nothing here is a second implementation of a rule: a method is its async twin's name, parameters,
defaults and docstring with one line that runs it. ``tests/test_ring_blocking.py`` holds the two
surfaces equal.
"""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Callable, Coroutine, Mapping, Sequence
from typing import Any, Literal, TypeVar

from hoarddb import errors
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
from hoarddb.ring._batch import (
    RingBatch,
    RingBatchBucket,
    RingBatchResult,
)
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._client import DEFAULT_REQUEST_TIMEOUT, CallOptions, RingClient
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingDoc, RingIncAfter, RingUpdate, RingWriteResult
from hoarddb.ring._entity import RingEntity, RingStore
from hoarddb.ring._get_many_call import GetManyKey, GetManyResult
from hoarddb.ring._lease import RingLease, RingLeaseChange, RingLeaseRead
from hoarddb.ring._options import RingExpandSpec
from hoarddb.ring._store_reads import RingAggregatePage, RingElementPage, RingExpandedDocument
from hoarddb.ring._store_requests import HeapEntry, KeyedEntry
from hoarddb.ring._topology import RingTopology
from hoarddb.ring._users import (
    RingUserChange,
    RingUserDescription,
    RingUserGrant,
    RingUserList,
    RingUserResult,
)

__all__ = [
    "BlockingBatch",
    "BlockingBatchBucket",
    "BlockingBucket",
    "BlockingClient",
    "BlockingEntity",
    "BlockingStore",
]

# The turns of the loop that follow its last call, so that closed transports finish closing.
_DRAIN_TURNS = 10

_T = TypeVar("_T")
_F = TypeVar("_F", bound=Callable[..., object])


def _twin(source: Callable[..., object]) -> Callable[[_F], _F]:
    """Gives a blocking method the docstring of its async twin, so the two cannot say different
    things."""

    def copy(function: _F) -> _F:
        function.__doc__ = source.__doc__
        return function

    return copy


class _LoopThread:
    """One event loop on a daemon thread. A daemon, so a program that forgets ``close`` still
    exits; ``close`` is what ends it cleanly."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._closed = False
        self._thread = threading.Thread(target=self._serve, name="hoarddb-ring-loop", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_forever()
            # A transport closes its socket on the turn after close(): give those turns to run,
            # or a socket outlives the client.
            for _ in range(_DRAIN_TURNS):
                self._loop.run_until_complete(asyncio.sleep(0))
            self._loop.run_until_complete(self._loop.shutdown_asyncgens())
        finally:
            self._loop.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def run(self, make: Callable[[], Coroutine[Any, Any, _T]]) -> _T:
        """Runs the coroutine ``make`` builds on the loop and waits for its result. The coroutine
        is built only when the loop is open, so a closed client leaves nothing un-awaited. A caller
        that is interrupted while it waits cancels the call."""
        if self._closed:
            raise _closed_error()
        coroutine = make()
        try:
            future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        except RuntimeError:
            coroutine.close()
            raise _closed_error() from None
        try:
            return future.result()
        except BaseException:
            future.cancel()
            raise

    def stop(self) -> None:
        """Stops the loop and ends the thread. Safe to call twice."""
        if self._closed:
            return
        self._closed = True
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()


def _closed_error() -> errors.ClientClosedError:
    return errors.ClientClosedError(
        "The client was closed, so the call was not sent. Dial again to send it",
        operation="request",
    )


class BlockingClient:
    """A client of one ring node whose calls block the calling thread."""

    def __init__(self, thread: _LoopThread, client: RingClient) -> None:
        self._thread = thread
        self._client = client

    @classmethod
    @_twin(RingClient.dial)
    def dial(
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
    ) -> BlockingClient:
        thread = _LoopThread()
        try:
            client = thread.run(
                lambda: RingClient.dial(
                    address=address,
                    user=user,
                    password=password,
                    fingerprint=fingerprint,
                    insecure_reason=insecure_reason,
                    known_servers_path=known_servers_path,
                    use_known_servers=use_known_servers,
                    client_name=client_name,
                    no_resend=no_resend,
                    request_timeout=request_timeout,
                    pool_size=pool_size,
                    dial_timeout=dial_timeout,
                )
            )
        except BaseException:
            thread.stop()
            raise
        return cls(thread, client)

    @_twin(RingClient.create_database)
    def create_database(
        self,
        name: str,
        *,
        rf: int | None = None,
        if_not_exists: bool = False,
        call: CallOptions | None = None,
    ) -> RingDatabaseInfo | None:
        return self._thread.run(
            lambda: self._client.create_database(
                name, rf=rf, if_not_exists=if_not_exists, call=call
            )
        )

    @_twin(RingClient.create_bucket)
    def create_bucket(
        self,
        database: str,
        name: str,
        fields: Sequence[RingFieldDecl],
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        return self._thread.run(lambda: self._client.create_bucket(database, name, fields, call))

    @_twin(RingClient.bucket)
    def bucket(self, database: str, name: str) -> BlockingBucket:
        # Built on the loop thread: a bucket handle reads nothing from the loop, but the asyncio
        # client is only ever touched from there.
        async def make() -> RingBucket:
            return self._client.bucket(database, name)

        return BlockingBucket(self._thread, self._thread.run(make))

    @_twin(RingClient.get_many)
    def get_many(
        self, keys: Sequence[GetManyKey], call: CallOptions | None = None
    ) -> list[GetManyResult]:
        return self._thread.run(lambda: self._client.get_many(keys, call))

    @_twin(RingClient.next_request_id)
    def next_request_id(self) -> bytes:
        return self._client.next_request_id()

    @_twin(RingClient.new_batch)
    def new_batch(self) -> BlockingBatch:
        async def make() -> RingBatch:
            return self._client.new_batch()

        return BlockingBatch(self._thread, self._thread.run(make))

    @_twin(RingClient.describe_bucket)
    def describe_bucket(
        self, database: str, name: str, call: CallOptions | None = None
    ) -> RingBucketInfo:
        return self._thread.run(lambda: self._client.describe_bucket(database, name, call))

    @_twin(RingClient.topology)
    def topology(
        self, have: RingTopology | None = None, call: CallOptions | None = None
    ) -> RingTopology:
        return self._thread.run(lambda: self._client.topology(have, call))

    @_twin(RingClient.create_database_with_storage)
    def create_database_with_storage(
        self, name: str, rf: int, storage: str, call: CallOptions | None = None
    ) -> RingDatabaseInfo | None:
        return self._thread.run(
            lambda: self._client.create_database_with_storage(name, rf, storage, call)
        )

    @_twin(RingClient.create_database_buffered)
    def create_database_buffered(
        self, name: str, rf: int, storage: str, call: CallOptions | None = None
    ) -> RingDatabaseInfo | None:
        return self._thread.run(
            lambda: self._client.create_database_buffered(name, rf, storage, call)
        )

    @_twin(RingClient.create_bucket_expiring)
    def create_bucket_expiring(
        self,
        database: str,
        name: str,
        expire_field: str,
        fields: Sequence[RingFieldDecl],
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        return self._thread.run(
            lambda: self._client.create_bucket_expiring(database, name, expire_field, fields, call)
        )

    @_twin(RingClient.alter_bucket)
    def alter_bucket(
        self,
        database: str,
        name: str,
        change: RingAlterChange,
        call: CallOptions | None = None,
    ) -> RingBucketInfo:
        return self._thread.run(lambda: self._client.alter_bucket(database, name, change, call))

    @_twin(RingClient.drop_bucket)
    def drop_bucket(
        self, database: str, name: str, confirm: str, call: CallOptions | None = None
    ) -> None:
        return self._thread.run(lambda: self._client.drop_bucket(database, name, confirm, call))

    @_twin(RingClient.drop_bucket_expecting)
    def drop_bucket_expecting(
        self,
        database: str,
        name: str,
        confirm: str,
        expect: int,
        call: CallOptions | None = None,
    ) -> None:
        return self._thread.run(
            lambda: self._client.drop_bucket_expecting(database, name, confirm, expect, call)
        )

    @_twin(RingClient.show_buckets)
    def show_buckets(
        self,
        database: str,
        page: RingPageRequest | None = None,
        call: CallOptions | None = None,
    ) -> RingBucketPage:
        return self._thread.run(lambda: self._client.show_buckets(database, page, call))

    @_twin(RingClient.show_databases)
    def show_databases(
        self, page: RingPageRequest | None = None, call: CallOptions | None = None
    ) -> RingDatabasePage:
        return self._thread.run(lambda: self._client.show_databases(page, call))

    @_twin(RingClient.sync_database)
    def sync_database(self, database: str, call: CallOptions | None = None) -> RingDatabaseSync:
        return self._thread.run(lambda: self._client.sync_database(database, call))

    @_twin(RingClient.alter_database_durable)
    def alter_database_durable(
        self, database: str, call: CallOptions | None = None
    ) -> RingDatabaseSync:
        return self._thread.run(lambda: self._client.alter_database_durable(database, call))

    @_twin(RingClient.alter_database)
    def alter_database(
        self, database: str, rf: int, call: CallOptions | None = None
    ) -> RingDatabaseAlter:
        return self._thread.run(lambda: self._client.alter_database(database, rf, call))

    @_twin(RingClient.describe_database)
    def describe_database(
        self,
        database: str,
        page: RingPageRequest | None = None,
        call: CallOptions | None = None,
    ) -> RingDatabaseDescription:
        return self._thread.run(lambda: self._client.describe_database(database, page, call))

    @_twin(RingClient.describe_node)
    def describe_node(self, call: CallOptions | None = None) -> RingNodeDescription:
        return self._thread.run(lambda: self._client.describe_node(call))

    @_twin(RingClient.seeding_status)
    def seeding_status(
        self, query: RingSeedingQuery | None = None, call: CallOptions | None = None
    ) -> RingSeedingPage:
        return self._thread.run(lambda: self._client.seeding_status(query, call))

    @_twin(RingClient.seeding_retry)
    def seeding_retry(
        self, database: str, slot: int, call: CallOptions | None = None
    ) -> RingSeedingAction:
        return self._thread.run(lambda: self._client.seeding_retry(database, slot, call))

    @_twin(RingClient.seeding_forget)
    def seeding_forget(
        self, database: str, slot: int, anyway: bool = False, call: CallOptions | None = None
    ) -> RingSeedingAction:
        return self._thread.run(lambda: self._client.seeding_forget(database, slot, anyway, call))

    @_twin(RingClient.join)
    def join(
        self,
        node_id: str,
        addr: str,
        *,
        witness: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        return self._thread.run(
            lambda: self._client.join(node_id, addr, witness=witness, call=call)
        )

    @_twin(RingClient.join_with_key)
    def join_with_key(
        self,
        node_id: str,
        addr: str,
        key_id: str,
        *,
        witness: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        return self._thread.run(
            lambda: self._client.join_with_key(node_id, addr, key_id, witness=witness, call=call)
        )

    @_twin(RingClient.promote)
    def promote(self, node_id: str, call: CallOptions | None = None) -> RingMembershipResult:
        return self._thread.run(lambda: self._client.promote(node_id, call))

    @_twin(RingClient.leave)
    def leave(self, node_id: str, call: CallOptions | None = None) -> RingMembershipResult:
        return self._thread.run(lambda: self._client.leave(node_id, call))

    @_twin(RingClient.remove_node)
    def remove_node(
        self,
        node_id: str,
        *,
        accept_loss: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        return self._thread.run(
            lambda: self._client.remove_node(node_id, accept_loss=accept_loss, call=call)
        )

    @_twin(RingClient.replace_node)
    def replace_node(
        self, node_id: str, addr: str, call: CallOptions | None = None
    ) -> RingMembershipResult:
        return self._thread.run(lambda: self._client.replace_node(node_id, addr, call))

    @_twin(RingClient.replace_node_with_key)
    def replace_node_with_key(
        self,
        node_id: str,
        addr: str,
        key_id: str,
        *,
        accept_loss: bool = False,
        call: CallOptions | None = None,
    ) -> RingMembershipResult:
        return self._thread.run(
            lambda: self._client.replace_node_with_key(
                node_id, addr, key_id, accept_loss=accept_loss, call=call
            )
        )

    @_twin(RingClient.upgrade_status)
    def upgrade_status(self, call: CallOptions | None = None) -> RingUpgradeReport:
        return self._thread.run(lambda: self._client.upgrade_status(call))

    @_twin(RingClient.finalize)
    def finalize(self, to: int, call: CallOptions | None = None) -> RingMembershipResult:
        return self._thread.run(lambda: self._client.finalize(to, call))

    @_twin(RingClient.create_user)
    def create_user(
        self,
        name: str,
        password: str,
        roles: Sequence[RingUserGrant],
        expect_drop_seq: int = 0,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        return self._thread.run(
            lambda: self._client.create_user(name, password, roles, expect_drop_seq, call)
        )

    @_twin(RingClient.alter_user)
    def alter_user(
        self, name: str, change: RingUserChange, call: CallOptions | None = None
    ) -> RingUserResult:
        return self._thread.run(lambda: self._client.alter_user(name, change, call))

    @_twin(RingClient.drop_user)
    def drop_user(
        self, name: str, expect_seq: int | None = None, call: CallOptions | None = None
    ) -> RingUserResult:
        return self._thread.run(lambda: self._client.drop_user(name, expect_seq, call))

    @_twin(RingClient.grant_role)
    def grant_role(
        self,
        name: str,
        grant: RingUserGrant,
        expect_seq: int | None = None,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        return self._thread.run(lambda: self._client.grant_role(name, grant, expect_seq, call))

    @_twin(RingClient.revoke_role)
    def revoke_role(
        self,
        name: str,
        grant: RingUserGrant,
        expect_seq: int | None = None,
        call: CallOptions | None = None,
    ) -> RingUserResult:
        return self._thread.run(lambda: self._client.revoke_role(name, grant, expect_seq, call))

    @_twin(RingClient.show_users)
    def show_users(self, call: CallOptions | None = None) -> RingUserList:
        return self._thread.run(lambda: self._client.show_users(call))

    @_twin(RingClient.describe_user)
    def describe_user(self, name: str, call: CallOptions | None = None) -> RingUserDescription:
        return self._thread.run(lambda: self._client.describe_user(name, call))

    @property
    def password_min_length(self) -> int:
        """The shortest new password the server accepts, as it reported at login; 0 when it
        reported none."""
        return self._client.password_min_length

    def close(self) -> None:
        """Ends every connection and every call waiting on one, and the helper thread: the calls
        settle with ClientClosedError. Safe to call twice."""
        if self._thread.closed:
            return
        try:
            self._thread.run(self._client.aclose)
        finally:
            self._thread.stop()


class BlockingBucket:
    """A handle on one bucket of one database, whose calls block the calling thread."""

    def __init__(self, thread: _LoopThread, bucket: RingBucket) -> None:
        self._thread = thread
        # The asyncio handle this one wraps: ``GetManyKey(users.async_bucket, "ada")`` names this
        # bucket in ``BlockingClient.get_many``.
        self.async_bucket = bucket

    @_twin(RingBucket.info)
    def info(self, call: CallOptions | None = None) -> RingBucketInfo:
        return self._thread.run(lambda: self.async_bucket.info(call))

    @_twin(RingBucket.entity)
    def entity(self, doc_id: str) -> BlockingEntity:
        return BlockingEntity(self._thread, self, self.async_bucket.entity(doc_id))

    def __getitem__(self, doc_id: str) -> BlockingEntity:
        return self.entity(doc_id)

    @_twin(RingBucket.insert)
    def insert(self, doc_id: str, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.insert(doc_id, doc, call))

    @_twin(RingBucket.upsert)
    def upsert(self, doc_id: str, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.upsert(doc_id, doc, call))

    @_twin(RingBucket.delete)
    def delete(
        self,
        doc_id: str,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self.async_bucket.delete(doc_id, guard=guard, return_=return_, call=call)
        )

    @_twin(RingBucket.update)
    def update(
        self,
        doc_id: str,
        change: RingUpdate,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self.async_bucket.update(
                doc_id, change, guard=guard, return_=return_, call=call
            )
        )

    @_twin(RingBucket.get_many)
    def get_many(
        self,
        ids: Sequence[str],
        fields: Sequence[str] | None = None,
        call: CallOptions | None = None,
    ) -> list[GetManyResult]:
        return self._thread.run(lambda: self.async_bucket.get_many(ids, fields, call))

    @_twin(RingBucket.get)
    def get(self, doc_id: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self.async_bucket.get(doc_id, call))

    @_twin(RingBucket.push)
    def push(
        self, doc_id: str, field: str, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.push(doc_id, field, element, call))

    @_twin(RingBucket.push_heap)
    def push_heap(
        self,
        doc_id: str,
        field: str,
        entry_id: str,
        priority: int,
        element: object,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self.async_bucket.push_heap(doc_id, field, entry_id, priority, element, call)
        )

    @_twin(RingBucket.put)
    def put(
        self, doc_id: str, field: str, key: str, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.put(doc_id, field, key, element, call))

    @_twin(RingBucket.inc)
    def inc(
        self,
        doc_id: str,
        field: str,
        key: str,
        increments: Mapping[str, Any],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.inc(doc_id, field, key, increments, call))

    @_twin(RingBucket.inc_after)
    def inc_after(
        self,
        doc_id: str,
        field: str,
        key: str,
        increments: Mapping[str, Any],
        call: CallOptions | None = None,
    ) -> RingIncAfter:
        return self._thread.run(
            lambda: self.async_bucket.inc_after(doc_id, field, key, increments, call)
        )

    @_twin(RingBucket.pop)
    def pop(self, doc_id: str, field: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self.async_bucket.pop(doc_id, field, call))

    @_twin(RingBucket.pop_n)
    def pop_n(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> list[bytes]:
        return self._thread.run(lambda: self.async_bucket.pop_n(doc_id, field, count, call))

    @_twin(RingBucket.take)
    def take(self, doc_id: str, field: str, key: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self.async_bucket.take(doc_id, field, key, call))

    @_twin(RingBucket.claim)
    def claim(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> RingLease:
        return self._thread.run(lambda: self.async_bucket.claim(doc_id, field, count, call))

    @_twin(RingBucket.ack)
    def ack(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseChange:
        return self._thread.run(lambda: self.async_bucket.ack(doc_id, field, lease, call))

    @_twin(RingBucket.release)
    def release(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseChange:
        return self._thread.run(lambda: self.async_bucket.release(doc_id, field, lease, call))

    @_twin(RingBucket.extend)
    def extend(
        self,
        doc_id: str,
        field: str,
        lease: bytes,
        lease_ms: int,
        call: CallOptions | None = None,
    ) -> RingLeaseChange:
        return self._thread.run(
            lambda: self.async_bucket.extend(doc_id, field, lease, lease_ms, call)
        )

    @_twin(RingBucket.lease_get)
    def lease_get(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseRead:
        return self._thread.run(lambda: self.async_bucket.lease_get(doc_id, field, lease, call))

    @_twin(RingBucket.field)
    def field(self, doc_id: str, field: str) -> BlockingStore:
        return BlockingStore(self._thread, self, self.async_bucket.field(doc_id, field))

    @_twin(RingBucket.in_)
    def in_(self, batch: BlockingBatch) -> BlockingBatchBucket:
        handle = self.async_bucket.in_(batch.async_batch)
        return BlockingBatchBucket(self._thread, handle)

    @_twin(RingBucket.get_fields)
    def get_fields(
        self, doc_id: str, fields: Sequence[str], call: CallOptions | None = None
    ) -> bytes:
        return self._thread.run(lambda: self.async_bucket.get_fields(doc_id, fields, call))

    @_twin(RingBucket.get_expanded)
    def get_expanded(
        self,
        doc_id: str,
        fields: Sequence[str] | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingExpandedDocument:
        return self._thread.run(
            lambda: self.async_bucket.get_expanded(doc_id, fields, expand, local, call)
        )

    @_twin(RingBucket.push_many)
    def push_many(
        self,
        doc_id: str,
        field: str,
        elements: Sequence[object],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.push_many(doc_id, field, elements, call))

    @_twin(RingBucket.push_heap_many)
    def push_heap_many(
        self,
        doc_id: str,
        field: str,
        entries: Sequence[HeapEntry],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self.async_bucket.push_heap_many(doc_id, field, entries, call)
        )

    @_twin(RingBucket.put_many)
    def put_many(
        self,
        doc_id: str,
        field: str,
        entries: Sequence[KeyedEntry],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(lambda: self.async_bucket.put_many(doc_id, field, entries, call))

    @_twin(RingBucket.peek)
    def peek(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> list[bytes]:
        return self._thread.run(lambda: self.async_bucket.peek(doc_id, field, count, call))

    @_twin(RingBucket.peek_keyed)
    def peek_keyed(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> RingElementPage:
        return self._thread.run(lambda: self.async_bucket.peek_keyed(doc_id, field, count, call))

    @_twin(RingBucket.store_get)
    def store_get(
        self, doc_id: str, field: str, key: str, call: CallOptions | None = None
    ) -> bytes:
        return self._thread.run(lambda: self.async_bucket.store_get(doc_id, field, key, call))

    @_twin(RingBucket.store_list)
    def store_list(
        self,
        doc_id: str,
        field: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        return self._thread.run(
            lambda: self.async_bucket.store_list(doc_id, field, limit, after, call)
        )

    @_twin(RingBucket.store_list_expanded)
    def store_list_expanded(
        self,
        doc_id: str,
        field: str,
        limit: int = 0,
        after: bytes | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        return self._thread.run(
            lambda: self.async_bucket.store_list_expanded(
                doc_id, field, limit, after, expand, local, call
            )
        )

    @_twin(RingBucket.store_count)
    def store_count(self, doc_id: str, field: str, call: CallOptions | None = None) -> int:
        return self._thread.run(lambda: self.async_bucket.store_count(doc_id, field, call))

    @_twin(RingBucket.sum)
    def sum(
        self, doc_id: str, field: str, element_field: str, call: CallOptions | None = None
    ) -> int | float:
        return self._thread.run(lambda: self.async_bucket.sum(doc_id, field, element_field, call))

    @_twin(RingBucket.sum_by)
    def sum_by(
        self,
        doc_id: str,
        field: str,
        element_field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        return self._thread.run(
            lambda: self.async_bucket.sum_by(doc_id, field, element_field, by, limit, after, call)
        )

    @_twin(RingBucket.count_by)
    def count_by(
        self,
        doc_id: str,
        field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        return self._thread.run(
            lambda: self.async_bucket.count_by(doc_id, field, by, limit, after, call)
        )

    @_twin(RingBucket.describe_store)
    def describe_store(self, doc_id: str, field: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self.async_bucket.describe_store(doc_id, field, call))


class BlockingEntity:
    """One document of a bucket, whose calls block the calling thread."""

    def __init__(self, thread: _LoopThread, bucket: BlockingBucket, entity: RingEntity) -> None:
        self._thread = thread
        self._entity = entity
        self.bucket = bucket
        self.id = entity.id

    @_twin(RingEntity.store)
    def store(self, field: str) -> BlockingStore:
        return BlockingStore(self._thread, self.bucket, self._entity.store(field))

    @_twin(RingEntity.get)
    def get(self, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._entity.get(call))

    @_twin(RingEntity.insert)
    def insert(self, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self._entity.insert(doc, call))

    @_twin(RingEntity.upsert)
    def upsert(self, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self._entity.upsert(doc, call))

    @_twin(RingEntity.update)
    def update(
        self,
        change: RingUpdate,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self._entity.update(change, guard=guard, return_=return_, call=call)
        )

    @_twin(RingEntity.delete)
    def delete(
        self,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        return self._thread.run(
            lambda: self._entity.delete(guard=guard, return_=return_, call=call)
        )

    @_twin(RingEntity.get_fields)
    def get_fields(self, fields: Sequence[str], call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._entity.get_fields(fields, call))

    @_twin(RingEntity.get_expanded)
    def get_expanded(
        self,
        fields: Sequence[str] | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingExpandedDocument:
        return self._thread.run(lambda: self._entity.get_expanded(fields, expand, local, call))


class BlockingStore:
    """One store field of one document, whose calls block the calling thread."""

    def __init__(self, thread: _LoopThread, bucket: BlockingBucket, store: RingStore) -> None:
        self._thread = thread
        self._store = store
        self.bucket = bucket
        self.id = store.id
        self.field = store.field

    @_twin(RingStore.push)
    def push(self, element: object, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self._store.push(element, call))

    @_twin(RingStore.push_heap)
    def push_heap(
        self, entry_id: str, priority: int, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self._store.push_heap(entry_id, priority, element, call))

    @_twin(RingStore.put)
    def put(self, key: str, element: object, call: CallOptions | None = None) -> RingWriteResult:
        return self._thread.run(lambda: self._store.put(key, element, call))

    @_twin(RingStore.inc)
    def inc(
        self, key: str, increments: Mapping[str, Any], call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self._store.inc(key, increments, call))

    @_twin(RingStore.inc_after)
    def inc_after(
        self, key: str, increments: Mapping[str, Any], call: CallOptions | None = None
    ) -> RingIncAfter:
        return self._thread.run(lambda: self._store.inc_after(key, increments, call))

    @_twin(RingStore.pop)
    def pop(self, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._store.pop(call))

    @_twin(RingStore.pop_n)
    def pop_n(self, count: int, call: CallOptions | None = None) -> list[bytes]:
        return self._thread.run(lambda: self._store.pop_n(count, call))

    @_twin(RingStore.take)
    def take(self, key: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._store.take(key, call))

    @_twin(RingStore.claim)
    def claim(self, count: int, call: CallOptions | None = None) -> RingLease:
        return self._thread.run(lambda: self._store.claim(count, call))

    @_twin(RingStore.ack)
    def ack(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseChange:
        return self._thread.run(lambda: self._store.ack(lease, call))

    @_twin(RingStore.release)
    def release(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseChange:
        return self._thread.run(lambda: self._store.release(lease, call))

    @_twin(RingStore.extend)
    def extend(
        self, lease: bytes, lease_ms: int, call: CallOptions | None = None
    ) -> RingLeaseChange:
        return self._thread.run(lambda: self._store.extend(lease, lease_ms, call))

    @_twin(RingStore.lease_get)
    def lease_get(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseRead:
        return self._thread.run(lambda: self._store.lease_get(lease, call))

    @_twin(RingStore.push_many)
    def push_many(
        self, elements: Sequence[object], call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self._store.push_many(elements, call))

    @_twin(RingStore.push_heap_many)
    def push_heap_many(
        self, entries: Sequence[HeapEntry], call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self._store.push_heap_many(entries, call))

    @_twin(RingStore.put_many)
    def put_many(
        self, entries: Sequence[KeyedEntry], call: CallOptions | None = None
    ) -> RingWriteResult:
        return self._thread.run(lambda: self._store.put_many(entries, call))

    @_twin(RingStore.peek)
    def peek(self, count: int, call: CallOptions | None = None) -> list[bytes]:
        return self._thread.run(lambda: self._store.peek(count, call))

    @_twin(RingStore.peek_keyed)
    def peek_keyed(self, count: int, call: CallOptions | None = None) -> RingElementPage:
        return self._thread.run(lambda: self._store.peek_keyed(count, call))

    @_twin(RingStore.get)
    def get(self, key: str, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._store.get(key, call))

    @_twin(RingStore.list)
    def list(
        self, limit: int = 0, after: bytes | None = None, call: CallOptions | None = None
    ) -> RingElementPage:
        return self._thread.run(lambda: self._store.list(limit, after, call))

    @_twin(RingStore.list_expanded)
    def list_expanded(
        self,
        limit: int = 0,
        after: bytes | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        return self._thread.run(
            lambda: self._store.list_expanded(limit, after, expand, local, call)
        )

    @_twin(RingStore.count)
    def count(self, call: CallOptions | None = None) -> int:
        return self._thread.run(lambda: self._store.count(call))

    @_twin(RingStore.sum)
    def sum(self, element_field: str, call: CallOptions | None = None) -> int | float:
        return self._thread.run(lambda: self._store.sum(element_field, call))

    @_twin(RingStore.sum_by)
    def sum_by(
        self,
        element_field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        return self._thread.run(lambda: self._store.sum_by(element_field, by, limit, after, call))

    @_twin(RingStore.count_by)
    def count_by(
        self,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        return self._thread.run(lambda: self._store.count_by(by, limit, after, call))

    @_twin(RingStore.describe)
    def describe(self, call: CallOptions | None = None) -> bytes:
        return self._thread.run(lambda: self._store.describe(call))


class BlockingBatch:
    """A batch, whose calls block the calling thread: queue writes on handles made with
    ``bucket.in_(batch)`` and send them in one call."""

    def __init__(self, thread: _LoopThread, batch: RingBatch) -> None:
        self._thread = thread
        self.async_batch = batch

    @_twin(RingBatch.len)
    def len(self) -> int:
        return self.async_batch.len()

    @_twin(RingBatch.send)
    def send(self, call: CallOptions | None = None) -> RingBatchResult:
        return self._thread.run(lambda: self.async_batch.send(call))


class BlockingBatchBucket(BlockingBucket):
    """A bucket whose writes queue on a batch: every queuing method answers nothing, which these
    signatures say. Its read methods are refused when called, because a batch carries writes
    only."""

    @_twin(RingBatchBucket.insert)
    def insert(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().insert(*args, **kwargs)

    @_twin(RingBatchBucket.upsert)
    def upsert(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().upsert(*args, **kwargs)

    @_twin(RingBatchBucket.update)
    def update(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().update(*args, **kwargs)

    @_twin(RingBatchBucket.delete)
    def delete(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().delete(*args, **kwargs)

    @_twin(RingBatchBucket.push)
    def push(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().push(*args, **kwargs)

    @_twin(RingBatchBucket.push_heap)
    def push_heap(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().push_heap(*args, **kwargs)

    @_twin(RingBatchBucket.push_many)
    def push_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().push_many(*args, **kwargs)

    @_twin(RingBatchBucket.push_heap_many)
    def push_heap_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().push_heap_many(*args, **kwargs)

    @_twin(RingBatchBucket.put)
    def put(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().put(*args, **kwargs)

    @_twin(RingBatchBucket.put_many)
    def put_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().put_many(*args, **kwargs)

    @_twin(RingBatchBucket.inc)
    def inc(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().inc(*args, **kwargs)

    @_twin(RingBatchBucket.inc_after)
    def inc_after(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().inc_after(*args, **kwargs)

    @_twin(RingBatchBucket.pop)
    def pop(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().pop(*args, **kwargs)

    @_twin(RingBatchBucket.pop_n)
    def pop_n(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().pop_n(*args, **kwargs)

    @_twin(RingBatchBucket.take)
    def take(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().take(*args, **kwargs)

    @_twin(RingBatchBucket.claim)
    def claim(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().claim(*args, **kwargs)

    @_twin(RingBatchBucket.ack)
    def ack(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().ack(*args, **kwargs)

    @_twin(RingBatchBucket.release)
    def release(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().release(*args, **kwargs)

    @_twin(RingBatchBucket.extend)
    def extend(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().extend(*args, **kwargs)
