# SPDX-License-Identifier: Apache-2.0
"""Handles on one document and on one of its stores. A handle holds a bucket and an id (and a
field) and sends nothing until a method is called; each method sends the frame the RingBucket
method of the same name sends, and returns its answer and its errors unchanged.
``ada.store("Purchases").push(x)`` is ``users.push("ada", "Purchases", x)``. The Go driver's Entity
and Store are the reference. No per-bucket cost: a handle is two or three references, made per use
and never kept."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal

from hoarddb.ring._docs import RingDoc, RingIncAfter, RingUpdate, RingWriteResult
from hoarddb.ring._lease import RingLease, RingLeaseChange, RingLeaseRead
from hoarddb.ring._store_reads import (
    RingAggregatePage,
    RingElementPage,
    RingExpandedDocument,
)
from hoarddb.ring._store_requests import HeapEntry, KeyedEntry

if TYPE_CHECKING:
    from collections.abc import Sequence

    from hoarddb.ring._bucket import RingBucket
    from hoarddb.ring._client import CallOptions
    from hoarddb.ring._options import RingExpandSpec


class RingEntity:
    """One document of a bucket: the thing the data is about (a user, an order, a device)."""

    __slots__ = ("bucket", "id")

    def __init__(self, bucket: RingBucket, doc_id: str) -> None:
        self.bucket = bucket
        self.id = doc_id

    def store(self, field: str) -> RingStore:
        """The handle for this document's store field ``field``. It sends nothing."""
        return RingStore(self.bucket, self.id, field)

    async def get(self, call: CallOptions | None = None) -> bytes:
        """Reads the document as stored (its scalar fields, not its stores) and returns its BSON
        bytes. A missing document is a NotFoundError. See ``RingBucket.get``."""
        return await self.bucket.get(self.id, call)

    async def get_fields(self, fields: Sequence[str], call: CallOptions | None = None) -> bytes:
        """``get`` of only the named scalar fields. See ``RingBucket.get_fields``."""
        return await self.bucket.get_fields(self.id, fields, call)

    async def get_expanded(
        self,
        fields: Sequence[str] | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingExpandedDocument:
        """``get`` with the documents its fields point at. See ``RingBucket.get_expanded``."""
        return await self.bucket.get_expanded(self.id, fields, expand, local, call)

    async def insert(self, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        """Creates the document with the given scalar fields. A document that exists is an error.
        See ``RingBucket.insert``."""
        return await self.bucket.insert(self.id, doc, call)

    async def upsert(self, doc: RingDoc, call: CallOptions | None = None) -> RingWriteResult:
        """Creates the document or replaces its scalar fields; its stores are kept. See
        ``RingBucket.upsert``."""
        return await self.bucket.upsert(self.id, doc, call)

    async def update(
        self,
        change: RingUpdate,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Changes scalar fields of the document, which must exist. See ``RingBucket.update``."""
        return await self.bucket.update(self.id, change, guard=guard, return_=return_, call=call)

    async def delete(
        self,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Removes the document and the stores it carries. See ``RingBucket.delete``."""
        return await self.bucket.delete(self.id, guard=guard, return_=return_, call=call)


class RingStore:
    """One store field of one document: that document's own queue, stack, map, ordered map or
    heap, of the type the bucket declares for the field."""

    __slots__ = ("bucket", "field", "id")

    def __init__(self, bucket: RingBucket, doc_id: str, field: str) -> None:
        self.bucket = bucket
        self.id = doc_id
        self.field = field

    async def push(self, element: object, call: CallOptions | None = None) -> RingWriteResult:
        """Appends an element to a fifoStore or lifoStore. See ``RingBucket.push``."""
        return await self.bucket.push(self.id, self.field, element, call)

    async def push_heap(
        self, entry_id: str, priority: int, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Adds an element to a heapStore under ``entry_id`` and ``priority``. See
        ``RingBucket.push_heap``."""
        return await self.bucket.push_heap(self.id, self.field, entry_id, priority, element, call)

    async def put(
        self, key: str, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Stores an element under ``key`` in a hashStore or btreeStore. See
        ``RingBucket.put``."""
        return await self.bucket.put(self.id, self.field, key, element, call)

    async def inc(
        self, key: str, increments: Mapping[str, Any], call: CallOptions | None = None
    ) -> RingWriteResult:
        """Adds to the numbers of the element under ``key`` in a hashStore or btreeStore. See
        ``RingBucket.inc``."""
        return await self.bucket.inc(self.id, self.field, key, increments, call)

    async def inc_after(
        self, key: str, increments: Mapping[str, Any], call: CallOptions | None = None
    ) -> RingIncAfter:
        """``inc`` that also returns the element as it stands after the add. See
        ``RingBucket.inc_after``."""
        return await self.bucket.inc_after(self.id, self.field, key, increments, call)

    async def pop(self, call: CallOptions | None = None) -> bytes:
        """Removes and returns the next element of a fifoStore or lifoStore. An empty store is a
        NotFoundError. See ``RingBucket.pop``."""
        return await self.bucket.pop(self.id, self.field, call)

    async def pop_n(self, count: int, call: CallOptions | None = None) -> list[bytes]:
        """Removes and returns up to ``count`` elements (1 to 100). An empty store gives an empty
        list. See ``RingBucket.pop_n``."""
        return await self.bucket.pop_n(self.id, self.field, count, call)

    async def take(self, key: str, call: CallOptions | None = None) -> bytes:
        """Removes and returns the element under ``key`` in a hashStore or btreeStore. An absent
        key is a NotFoundError. See ``RingBucket.take``."""
        return await self.bucket.take(self.id, self.field, key, call)

    async def claim(self, count: int, call: CallOptions | None = None) -> RingLease:
        """Leases up to ``count`` messages. See ``RingBucket.claim``."""
        return await self.bucket.claim(self.id, self.field, count, call)

    async def ack(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseChange:
        """Confirms a lease. See ``RingBucket.ack``."""
        return await self.bucket.ack(self.id, self.field, lease, call)

    async def release(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseChange:
        """Gives a lease back. See ``RingBucket.release``."""
        return await self.bucket.release(self.id, self.field, lease, call)

    async def extend(
        self, lease: bytes, lease_ms: int, call: CallOptions | None = None
    ) -> RingLeaseChange:
        """Moves a lease's deadline. See ``RingBucket.extend``."""
        return await self.bucket.extend(self.id, self.field, lease, lease_ms, call)

    async def lease_get(self, lease: bytes, call: CallOptions | None = None) -> RingLeaseRead:
        """Reads a lease. See ``RingBucket.lease_get``."""
        return await self.bucket.lease_get(self.id, self.field, lease, call)

    # ---- many-element writes -------------------------------------------------------------------

    async def push_many(
        self, elements: Sequence[object], call: CallOptions | None = None
    ) -> RingWriteResult:
        """Appends elements, in order, to a fifoStore or lifoStore, all or none. See
        ``RingBucket.push_many``."""
        return await self.bucket.push_many(self.id, self.field, elements, call)

    async def push_heap_many(
        self, entries: Sequence[HeapEntry], call: CallOptions | None = None
    ) -> RingWriteResult:
        """Adds entries to a heapStore, all or none. See ``RingBucket.push_heap_many``."""
        return await self.bucket.push_heap_many(self.id, self.field, entries, call)

    async def put_many(
        self, entries: Sequence[KeyedEntry], call: CallOptions | None = None
    ) -> RingWriteResult:
        """Stores each element under its key in a hashStore or btreeStore, all or none. See
        ``RingBucket.put_many``."""
        return await self.bucket.put_many(self.id, self.field, entries, call)

    # ---- reads ---------------------------------------------------------------------------------

    async def peek(self, count: int, call: CallOptions | None = None) -> list[bytes]:
        """Returns up to ``count`` elements a pop would take. See ``RingBucket.peek``."""
        return await self.bucket.peek(self.id, self.field, count, call)

    async def peek_keyed(self, count: int, call: CallOptions | None = None) -> RingElementPage:
        """``peek`` that also returns entry ids and priorities. See ``RingBucket.peek_keyed``."""
        return await self.bucket.peek_keyed(self.id, self.field, count, call)

    async def get(self, key: str, call: CallOptions | None = None) -> bytes:
        """Reads one element by key or entry id. See ``RingBucket.store_get``."""
        return await self.bucket.store_get(self.id, self.field, key, call)

    async def list(
        self, limit: int = 0, after: bytes | None = None, call: CallOptions | None = None
    ) -> RingElementPage:
        """Reads one page of the store. See ``RingBucket.store_list``."""
        return await self.bucket.store_list(self.id, self.field, limit, after, call)

    async def list_expanded(
        self,
        limit: int = 0,
        after: bytes | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        """Reads one page with the documents its element keys name. See
        ``RingBucket.store_list_expanded``."""
        return await self.bucket.store_list_expanded(
            self.id, self.field, limit, after, expand, local, call
        )

    async def count(self, call: CallOptions | None = None) -> int:
        """How many elements the store holds. See ``RingBucket.store_count``."""
        return await self.bucket.store_count(self.id, self.field, call)

    async def sum(self, element_field: str, call: CallOptions | None = None) -> int | float:
        """The maintained sum over the store. See ``RingBucket.sum``."""
        return await self.bucket.sum(self.id, self.field, element_field, call)

    async def sum_by(
        self,
        element_field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        """The sums per value of ``by``. See ``RingBucket.sum_by``."""
        return await self.bucket.sum_by(self.id, self.field, element_field, by, limit, after, call)

    async def count_by(
        self,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        """The element counts per value of ``by``. See ``RingBucket.count_by``."""
        return await self.bucket.count_by(self.id, self.field, by, limit, after, call)

    async def describe(self, call: CallOptions | None = None) -> bytes:
        """Every aggregate the store keeps and its current value. See
        ``RingBucket.describe_store``."""
        return await self.bucket.describe_store(self.id, self.field, call)
