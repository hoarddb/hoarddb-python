# SPDX-License-Identifier: Apache-2.0
"""A handle on one bucket. It holds no connection and does no I/O until a method is called; the
bucket's header is learned on first use and cached on the client. ``keyed`` is the one path every
keyed method of a later unit goes through: a port of the Go driver's Bucket.keyed, rule for rule.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, cast

from hoarddb import errors
from hoarddb._deadline import Deadline
from hoarddb.ring._constants import CODES, WRITE_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingDoc, RingIncAfter, RingUpdate, RingWriteResult
from hoarddb.ring._document_requests import (
    delete_request,
    get_request,
    update_request,
    whole_write_request,
    write_result_of,
)
from hoarddb.ring._entity import RingEntity, RingStore
from hoarddb.ring._errors import (
    refusal_of,
    ring_error_of,
    stale_bucket_id,
    stale_header,
)
from hoarddb.ring._get_many_call import GetManyKey, GetManyResult
from hoarddb.ring._keyed import RingKeyedRequest, encode_ring_keyed
from hoarddb.ring._lease import (
    ACK,
    CLAIM,
    EXTEND,
    RELEASE,
    RingLease,
    RingLeaseChange,
    RingLeaseRead,
    check_claim_count,
    check_extend_ms,
    lease_change_of,
    lease_copy,
    lease_get_request,
    lease_of,
    lease_read_of,
    lease_write_request,
)
from hoarddb.ring._options import RingExpandSpec
from hoarddb.ring._outcome import OutcomeTrail, declared_unknown_outcome, fold_trail
from hoarddb.ring._primitives import encode_string_id
from hoarddb.ring._reply import RingReply, decode_ring_reply
from hoarddb.ring._store_reads import (
    RingAggregatePage,
    RingElementPage,
    RingExpandedDocument,
    aggregate_page_of,
    count_by_request,
    describe_store_request,
    element_page_of,
    get_expanded_request,
    get_fields_request,
    peek_keyed_request,
    store_count_of,
    store_count_request,
    store_get_request,
    store_list_expanded_request,
    store_list_request,
    sum_by_request,
    sum_of,
    sum_request,
)
from hoarddb.ring._store_requests import (
    INC,
    POP,
    PUSH_HEAP,
    PUSH_MANY_HEAP,
    PUSH_MANY_QUEUE,
    PUSH_QUEUE,
    PUT,
    PUT_MANY,
    TAKE,
    HeapEntry,
    KeyedEntry,
    VerbCall,
    heap_push_argument,
    inc_argument,
    pop_argument,
    push_argument,
    push_heap_many_argument,
    push_many_argument,
    put_argument,
    put_many_argument,
    store_verb_request,
    take_argument,
)
from hoarddb.ring._undeclared import UndeclaredFieldError

__all__ = ["RingBucket", "UndeclaredFieldError"]

if TYPE_CHECKING:
    from hoarddb.ring._batch import RingBatch, RingBatchBucket
    from hoarddb.ring._client import CallOptions, RingClient

_FIELD_TYPE: Final = next(entry["value"] for entry in CODES if entry["name"] == "FIELD_TYPE")


class RingBucket:
    """A handle on one bucket of one database."""

    def __init__(
        self, client: RingClient, database: str, name: str, batch: RingBatch | None = None
    ) -> None:
        self._client = client
        self.database = database
        self.name = name
        # The batch this handle queues its writes on, or None when it sends them.
        self._batch = batch

    @property
    def client(self) -> RingClient:
        """The client this handle was made with. Internal."""
        return self._client

    @property
    def where(self) -> str:
        """``database.bucket``, for messages."""
        return f"{self.database}.{self.name}"

    @property
    def queued(self) -> bool:
        """Whether this handle queues its writes on a batch, which a read must refuse. Internal."""
        return self._batch is not None

    async def info(self, call: CallOptions | None = None) -> RingBucketInfo:
        """The bucket's header, from the cache or, the first time, from describe_bucket."""
        return await self._info(self._client.deadline_of(call))

    def entity(self, doc_id: str) -> RingEntity:
        """The handle for document ``doc_id``: its methods are this bucket's with the id already
        given. It sends nothing, and the document need not exist. ``bucket[doc_id]`` is the same
        handle."""
        return RingEntity(self, doc_id)

    def field(self, doc_id: str, field: str) -> RingStore:
        """The handle for one store field of document ``doc_id``: its methods are this bucket's
        store methods with the id and the field already given. It sends nothing.
        ``entity(doc_id).store(field)`` is the same handle."""
        return self.entity(doc_id).store(field)

    def in_(self, batch: RingBatch) -> RingBatchBucket:
        """A handle on the same bucket whose write methods queue their operation on ``batch``
        instead of sending it, and answer nothing: the real answer is in the ``RingBatchResult``
        that ``batch.send()`` returns. Its read methods are refused, since a batch carries writes
        only. Pass ``request_id`` and ``write_deadline_ms`` to ``send``, not to a method."""
        from hoarddb.ring._batch import RingBatchBucket  # a cycle at import time only

        return RingBatchBucket(self._client, self.database, self.name, batch)

    def __getitem__(self, doc_id: str) -> RingEntity:
        return self.entity(doc_id)

    def __iter__(self) -> NoReturn:
        # Without this, Python would walk a bucket as a sequence, asking for entity 0, 1, 2 ...
        raise TypeError(
            f"bucket {self.where} is not iterable: it has no list of documents to walk. "
            'Name a document with bucket["ada"], or read several with get_many'
        )

    async def _info(self, deadline: Deadline) -> RingBucketInfo:
        held = self._client.cached_header(self.database, self.name)
        if held is not None:
            return held
        return await self._client.describe_with(self.database, self.name, deadline)

    async def keyed(
        self,
        call: CallOptions | None,
        build: Callable[[RingBucketInfo], RingKeyedRequest],
    ) -> RingReply:
        """Sends the request ``build`` makes and returns its reply. On SCHEMA_NOT_CURRENT it
        learns the bucket's header again and sends the request once more under the same request
        id: the refusal wrote nothing, so the id is still unused. A request that names a field the
        cached header does not declare also learns the header again, once, because an alter by
        another client may have added the field since. An unknown-bucket-id refusal does the same
        once, but only when the bucket's header really changed (a dropped bucket created again
        under the same name); an unchanged header means the refusal is true and is returned. With
        ``no_resend`` neither refusal is followed by a second send, so the keyed frame goes out at
        most once; a describe can still go before it.

        The write_outcome trail is one for the whole request id: every send of it, before and
        after a header refresh, adds to it, so a write that may have applied in an earlier send is
        never reported as untouched because the last send was refused. One deadline covers the
        whole call. Internal: the keyed methods of the document and store units call this."""
        if self._batch is not None:
            return await self._batch.queue(self, call, build)
        client = self._client
        deadline = client.deadline_of(call)
        request_id = call.request_id if call is not None else None
        if request_id is None:
            request_id = client.next_request_id()
        write_deadline_ms = call.write_deadline_ms if call is not None else 0
        info = await self._info(deadline)
        refreshed_schema = False
        redescribed = False
        relearned = False
        trail = OutcomeTrail()  # spans every send under this request id, a header refresh included
        while True:
            try:
                request = build(info)
            except UndeclaredFieldError as undeclared:
                if relearned:
                    # Still undeclared after the header was refreshed: the name is wrong, not
                    # stale.
                    raise ring_error_of(
                        message=str(undeclared),
                        ring_code=_FIELD_TYPE,
                        operation="keyed",
                        target=self.where,
                    ) from None
                relearned = True
                info = await client.describe_with(self.database, self.name, deadline)
                continue
            request = dataclasses.replace(
                request,
                prologue=dataclasses.replace(request.prologue, deadline_ms=write_deadline_ms),
            )
            body = encode_ring_keyed(request)
            try:
                payload = await client.call_keyed(self, request, request_id, body, trail, deadline)
            except Exception as error:
                failure = error
            else:
                return decode_ring_reply(payload)
            if declared_unknown_outcome(failure):
                # The write may have applied: the refusal inside is not a reason to send it again.
                raise failure
            refusal = refusal_of(failure)
            if refusal is not None and client.no_resend and stale_header(refusal):
                # One frame per call: the refusal goes back as it came. Forgetting the header
                # makes the next call describe the bucket, so the caller is not stuck on it.
                client.forget_header(self.database, self.name)
                raise self._folded(failure, request_id, trail)
            if (
                refusal is not None
                and refusal.code == "SCHEMA_NOT_CURRENT"
                and not refreshed_schema
            ):
                refreshed_schema = True
                info = await client.describe_with(self.database, self.name, deadline)
                continue
            if refusal is not None and stale_bucket_id(refusal) and not redescribed:
                redescribed = True
                fresh = await client.describe_with(self.database, self.name, deadline)
                changed = (
                    fresh.id != info.id
                    or fresh.decl_version != info.decl_version
                    or fresh.schema_version_seen != info.schema_version_seen
                )
                info = fresh
                if changed:
                    continue
            raise self._folded(failure, request_id, trail)

    @staticmethod
    def _folded(failure: Exception, request_id: bytes, trail: OutcomeTrail) -> BaseException:
        # fold_trail returns the error it was given, or a wrapper of it: always an exception.
        return cast("BaseException", fold_trail(failure, request_id, trail))

    # ---- documents -----------------------------------------------------------------------------

    async def insert(
        self, doc_id: str, doc: RingDoc, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Creates document ``doc_id`` with the given scalar fields. An id that exists is an
        error; a field the doc leaves out is absent."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call,
            lambda info: whole_write_request(
                info, self.where, WRITE_CLASS["OpInsert"], doc_id, doc
            ),
        )
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def upsert(
        self, doc_id: str, doc: RingDoc, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Creates document ``doc_id`` or replaces its scalar fields; the document's stores are
        kept."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call,
            lambda info: whole_write_request(
                info, self.where, WRITE_CLASS["OpUpsert"], doc_id, doc
            ),
        )
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def delete(
        self,
        doc_id: str,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Removes document ``doc_id`` and the stores it carries; with ``guard`` only while it
        holds, with ``return_="before"`` it sends the document back."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: delete_request(info, self.where, doc_id, guard, return_)
        )
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def update(
        self,
        doc_id: str,
        change: RingUpdate,
        *,
        guard: Mapping[str, Any] | None = None,
        return_: Literal["after", "before"] | None = None,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Changes the scalar fields of document ``doc_id``. The document must exist. Retry an
        update whose outcome you do not know under the same request id: an inc or a push is not
        idempotent by value, and the owner answers the retry from its dedupe window."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: update_request(info, self.where, doc_id, change, guard, return_)
        )
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def get_many(
        self,
        ids: Sequence[str],
        fields: Sequence[str] | None = None,
        call: CallOptions | None = None,
    ) -> list[GetManyResult]:
        """Reads the documents of ``ids`` of this bucket: one result per id, in order, however many
        frames and members that takes. See ``RingClient.get_many``."""
        return await self._client.get_many(
            [GetManyKey(self, doc_id, fields) for doc_id in ids], call
        )

    async def get(self, doc_id: str, call: CallOptions | None = None) -> bytes:
        """Reads document ``doc_id`` as stored (its scalar fields, not its stores) and returns its
        BSON bytes. A missing document is a NotFoundError."""
        encode_string_id(doc_id)
        reply = await self.keyed(call, lambda info: get_request(info, doc_id))
        return self._found(reply, doc_id, "get")

    async def get_fields(
        self, doc_id: str, fields: Sequence[str], call: CallOptions | None = None
    ) -> bytes:
        """``get`` of only ``_id_`` and the named scalar fields, in field-id order. A name the
        bucket does not declare, or that is a store field, is a FIELD_TYPE error that names the
        fix; the owner refuses it too. A scalar the document never set is absent from the answer."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: get_fields_request(info, self.where, doc_id, list(fields))
        )
        return self._found(reply, doc_id, "get_fields")

    async def get_expanded(
        self,
        doc_id: str,
        fields: Sequence[str] | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingExpandedDocument:
        """``get`` with the documents its fields point at, in one call. ``fields`` names the
        scalars to return (None: every declared scalar); ``expand`` names the far documents to
        read; ``local`` lets a ready copy on the node answer. The answer carries the document and
        the expansion document (one member per expanded field, each ``{expanded: true, doc}`` or
        ``{expanded: false, reason}``). A document the read does not find, or one its ``where``
        does not meet, is a NotFoundError."""
        encode_string_id(doc_id)
        wanted = None if expand is None else list(expand)
        names = None if fields is None else list(fields)
        reply = await self.keyed(
            call, lambda info: get_expanded_request(info, self.where, doc_id, names, wanted, local)
        )
        document = self._found(reply, doc_id, "get_expanded")
        expanded = (
            reply.expanded[0] if reply.expanded is not None and len(reply.expanded) == 1 else None
        )
        return RingExpandedDocument(document, expanded)

    def _found(self, reply: RingReply, doc_id: str, what: str) -> bytes:
        if reply.found is not True or reply.elements is None or len(reply.elements) != 1:
            raise errors.NotFoundError(
                f'no document "{doc_id}" in bucket {self.where}. Insert it first, or list the ids '
                "with a list",
                operation=what,
                target=self.where,
            )
        return reply.elements[0]

    # ---- stores --------------------------------------------------------------------------------

    async def _verb(
        self,
        doc_id: str,
        field: str,
        verb: VerbCall,
        argument: bytes | None,
        call: CallOptions | None,
    ) -> RingReply:
        return await self.keyed(
            call,
            lambda info: store_verb_request(info, self.where, doc_id, field, verb, argument),
        )

    async def push(
        self, doc_id: str, field: str, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Appends an element (a mapping, or the bytes of a BSON document) to the fifoStore or
        lifoStore field of document ``doc_id``."""
        encode_string_id(doc_id)
        reply = await self._verb(doc_id, field, PUSH_QUEUE, push_argument(element), call)
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def push_heap(
        self,
        doc_id: str,
        field: str,
        entry_id: str,
        priority: int,
        element: object,
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Adds an element to the heapStore field of document ``doc_id`` under ``entry_id`` (1 to
        1024 bytes) with ``priority``, any int64 except the lowest. The same priority and entry id
        overwrite; the heap hands out the highest priority first."""
        encode_string_id(doc_id)
        argument = heap_push_argument(field, entry_id, priority, element)
        return write_result_of(await self._verb(doc_id, field, PUSH_HEAP, argument, call))

    async def put(
        self, doc_id: str, field: str, key: str, element: object, call: CallOptions | None = None
    ) -> RingWriteResult:
        """Stores an element under ``key`` in the hashStore or btreeStore field of document
        ``doc_id``, replacing the one that has the key."""
        encode_string_id(doc_id)
        argument = put_argument(field, key, element)
        return write_result_of(await self._verb(doc_id, field, PUT, argument, call))

    async def inc(
        self,
        doc_id: str,
        field: str,
        key: str,
        increments: Mapping[str, Any],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Adds to the numbers of the element stored under ``key`` in a hashStore or btreeStore
        field, creating the element when the key is absent. ``increments`` maps dotted paths of at
        most three levels to the amount to add (an int or a float; a decimal is refused, so keep
        money in integer minor units). It is one write at the owner, so two callers never lose an
        add."""
        encode_string_id(doc_id)
        argument = inc_argument(field, key, increments, return_after=False)
        return write_result_of(await self._verb(doc_id, field, INC, argument, call))

    async def inc_after(
        self,
        doc_id: str,
        field: str,
        key: str,
        increments: Mapping[str, Any],
        call: CallOptions | None = None,
    ) -> RingIncAfter:
        """``inc`` that also returns the element as it stands after the add."""
        encode_string_id(doc_id)
        argument = inc_argument(field, key, increments, return_after=True)
        reply = await self._verb(doc_id, field, INC, argument, call)
        if self._batch is not None:
            return cast("RingIncAfter", self._queued_answer())
        result = write_result_of(reply)
        one = reply.elements[0] if reply.elements is not None and len(reply.elements) == 1 else None
        return RingIncAfter(one, result)

    def _removed(self, reply: RingReply, doc_id: str, field: str, what: str) -> bytes:
        if reply.found is not True or reply.elements is None or len(reply.elements) != 1:
            raise errors.NotFoundError(
                f'{what} of field "{field}" of "{doc_id}" in bucket {self.where} found nothing. '
                "Look without removing with a peek or a count",
                operation=what,
                target=self.where,
            )
        return reply.elements[0]

    async def pop(self, doc_id: str, field: str, call: CallOptions | None = None) -> bytes:
        """Removes and returns the next element of a fifoStore (the oldest) or lifoStore (the
        newest) field. An empty store is a NotFoundError."""
        encode_string_id(doc_id)
        reply = await self._verb(doc_id, field, POP, None, call)
        if self._batch is not None:
            return cast("bytes", self._queued_answer())
        return self._removed(reply, doc_id, field, "pop")

    async def pop_n(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> list[bytes]:
        """Removes and returns up to ``count`` elements (1 to 100) in the order ``count`` pops
        would take them. An empty store gives an empty list."""
        encode_string_id(doc_id)
        reply = await self._verb(doc_id, field, POP, pop_argument(count), call)
        if self._batch is not None:
            return cast("list[bytes]", self._queued_answer())
        return reply.elements or []

    async def take(
        self, doc_id: str, field: str, key: str, call: CallOptions | None = None
    ) -> bytes:
        """Removes and returns the element stored under ``key`` in a hashStore or btreeStore
        field. An absent key is a NotFoundError."""
        encode_string_id(doc_id)
        reply = await self._verb(doc_id, field, TAKE, take_argument(field, key), call)
        if self._batch is not None:
            return cast("bytes", self._queued_answer())
        return self._removed(reply, doc_id, field, "take")

    async def push_many(
        self,
        doc_id: str,
        field: str,
        elements: Sequence[object],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Appends elements, each a BSON document, in list order to the fifoStore or lifoStore
        field of document ``doc_id``, all of them or none. A call takes 1 to 1000 elements in an
        argument of at most 1 MiB; more, or none, is refused by the client before anything is
        sent, and a longer list is sent as several calls. The owner checks every element before it
        writes the first: a refused call names the first failing element by its index and has
        written nothing. A heapStore field is refused by the client, naming ``push_heap_many``."""
        encode_string_id(doc_id)
        argument = push_many_argument(elements)
        reply = await self._verb(doc_id, field, PUSH_MANY_QUEUE, argument, call)
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def push_heap_many(
        self,
        doc_id: str,
        field: str,
        entries: Sequence[HeapEntry],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Adds entries to the heapStore field of document ``doc_id``, all of them or none. Each
        entry is what ``push_heap`` takes: an entry id of 1 to 1024 bytes, a priority (any int64
        except the lowest) and the element. The limits and the all-or-none rule are those of
        ``push_many``; a priority and entry id named twice in one list is refused by the owner,
        naming both indexes."""
        encode_string_id(doc_id)
        argument = push_heap_many_argument(entries)
        reply = await self._verb(doc_id, field, PUSH_MANY_HEAP, argument, call)
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    async def put_many(
        self,
        doc_id: str,
        field: str,
        entries: Sequence[KeyedEntry],
        call: CallOptions | None = None,
    ) -> RingWriteResult:
        """Stores each element under its key in the hashStore or btreeStore field of document
        ``doc_id``, replacing an element that has the key, all of them or none. The limits and the
        all-or-none rule are those of ``push_many``. A key named twice in one list is refused by
        the owner, naming both indexes, rather than resolved by last-wins: give each key once."""
        encode_string_id(doc_id)
        argument = put_many_argument(entries)
        reply = await self._verb(doc_id, field, PUT_MANY, argument, call)
        return cast("RingWriteResult", self._queued_answer_or(write_result_of(reply)))

    # ---- store reads ---------------------------------------------------------------------------

    async def peek(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> list[bytes]:
        """Returns up to ``count`` elements (1 to 100) a pop would take, next first, without
        removing them. An empty store gives an empty list."""
        page = await self.peek_keyed(doc_id, field, count, call)
        return page.elements

    async def peek_keyed(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> RingElementPage:
        """``peek`` that also returns the entry ids and priorities of a heapStore's elements. A
        fifoStore or lifoStore has no keys."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: peek_keyed_request(info, self.where, doc_id, field, count)
        )
        return element_page_of(reply)

    async def store_get(
        self, doc_id: str, field: str, key: str, call: CallOptions | None = None
    ) -> bytes:
        """Reads the element a hashStore or btreeStore field holds under ``key``, or a heapStore
        field holds under entry id ``key``, without removing it. An absent key is a
        NotFoundError."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: store_get_request(info, self.where, doc_id, field, key)
        )
        if reply.found is not True or reply.elements is None or len(reply.elements) != 1:
            raise errors.NotFoundError(
                f'field "{field}" of "{doc_id}" in bucket {self.where} has no key "{key}". '
                "List the keys with store_list",
                operation="store_get",
                target=self.where,
            )
        return reply.elements[0]

    async def store_list(
        self,
        doc_id: str,
        field: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        """Reads one page of a store field, ``limit`` elements at most (0 means 100, the ceiling
        is 1000). Pass the previous page's ``cursor`` as ``after`` to continue; None starts at the
        first element."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: store_list_request(info, self.where, doc_id, field, limit, after)
        )
        return element_page_of(reply)

    async def store_list_expanded(
        self,
        doc_id: str,
        field: str,
        limit: int = 0,
        after: bytes | None = None,
        expand: Sequence[RingExpandSpec] | None = None,
        local: bool = False,
        call: CallOptions | None = None,
    ) -> RingElementPage:
        """``store_list`` of a hashStore or btreeStore that also reads, by key, the document each
        element key names in the far bucket: one call, one round trip, never a scan. ``expand``
        names the far bucket (or is absent when the field is declared ``of`` it); ``local`` lets a
        ready copy on the node answer. A key whose document is gone comes back with expanded
        false. The page says which side did in ``served``."""
        encode_string_id(doc_id)
        wanted = None if expand is None else list(expand)
        reply = await self.keyed(
            call,
            lambda info: store_list_expanded_request(
                info, self.where, doc_id, field, limit, after, wanted, local
            ),
        )
        return element_page_of(reply)

    async def store_count(self, doc_id: str, field: str, call: CallOptions | None = None) -> int:
        """Returns how many elements a store field holds."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: store_count_request(info, self.where, doc_id, field)
        )
        return store_count_of(reply, field)

    # ---- aggregates ----------------------------------------------------------------------------

    async def sum(
        self, doc_id: str, field: str, element_field: str, call: CallOptions | None = None
    ) -> int | float:
        """The maintained sum of ``element_field`` over a store field: 0 for an empty store. A
        whole number until a double was added to the store, a float after."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: sum_request(info, self.where, doc_id, field, element_field)
        )
        return sum_of(reply, field)

    async def sum_by(
        self,
        doc_id: str,
        field: str,
        element_field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        """One page of the sums of ``element_field`` per value of ``by``, in by order."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call,
            lambda info: sum_by_request(
                info, self.where, doc_id, field, element_field, by, limit, after
            ),
        )
        return aggregate_page_of(reply, field)

    async def count_by(
        self,
        doc_id: str,
        field: str,
        by: str,
        limit: int = 0,
        after: bytes | None = None,
        call: CallOptions | None = None,
    ) -> RingAggregatePage:
        """One page of the element counts per value of ``by``, in by order."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call,
            lambda info: count_by_request(info, self.where, doc_id, field, by, limit, after),
        )
        return aggregate_page_of(reply, field)

    async def describe_store(
        self, doc_id: str, field: str, call: CallOptions | None = None
    ) -> bytes:
        """Returns every aggregate a store field keeps and its current value, as BSON."""
        encode_string_id(doc_id)
        reply = await self.keyed(
            call, lambda info: describe_store_request(info, self.where, doc_id, field)
        )
        return aggregate_page_of(reply, field).document

    def _queued_answer(self) -> Any:
        """What a queued write answers: nothing. The batch-bound handle's typed method says None."""
        return None

    def _queued_answer_or(self, answer: Any) -> Any:
        return None if self._batch is not None else answer

    # ---- leases ------------------------------------------------------------------------------

    async def claim(
        self, doc_id: str, field: str, count: int, call: CallOptions | None = None
    ) -> RingLease:
        """Leases up to ``count`` messages (1 to 65535) from the fifoStore or lifoStore field of
        document ``doc_id`` without removing them. ``ack`` the lease when they are handled,
        ``release`` it to put them back, or let it run out. A store with nothing to lease gives the
        zero lease id and no messages. A claim is not idempotent: it is sent again by itself once
        after a refusal made before it took effect, and a claim whose outcome is unknown is
        retried under the same request id or recovered with ``lease_get``."""
        encode_string_id(doc_id)
        wanted = check_claim_count(count)
        reply = await self.keyed(
            call,
            lambda info: lease_write_request(info, self.where, doc_id, field, CLAIM, count=wanted),
        )
        if self._batch is not None:
            return cast("RingLease", self._queued_answer())
        return lease_of(reply)

    async def ack(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseChange:
        """Confirms a lease: its messages are removed for good. ``live`` of the answer stays False
        for an ack."""
        encode_string_id(doc_id)
        held = lease_copy(lease)
        reply = await self.keyed(
            call,
            lambda info: lease_write_request(info, self.where, doc_id, field, ACK, lease=held),
        )
        return cast("RingLeaseChange", self._queued_answer_or(lease_change_of(reply)))

    async def release(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseChange:
        """Gives a lease back: its messages return to the store. ``live`` says whether the lease
        was still live; an expired or unknown lease is an answer, not an error."""
        encode_string_id(doc_id)
        held = lease_copy(lease)
        reply = await self.keyed(
            call,
            lambda info: lease_write_request(info, self.where, doc_id, field, RELEASE, lease=held),
        )
        return cast("RingLeaseChange", self._queued_answer_or(lease_change_of(reply)))

    async def extend(
        self,
        doc_id: str,
        field: str,
        lease: bytes,
        lease_ms: int,
        call: CallOptions | None = None,
    ) -> RingLeaseChange:
        """Moves a live lease's deadline to ``lease_ms`` milliseconds (1000 to 3600000) from now.
        ``live`` says whether the lease was still live."""
        encode_string_id(doc_id)
        held = lease_copy(lease)
        until = check_extend_ms(lease_ms)
        reply = await self.keyed(
            call,
            lambda info: lease_write_request(
                info, self.where, doc_id, field, EXTEND, lease=held, until=until
            ),
        )
        return cast("RingLeaseChange", self._queued_answer_or(lease_change_of(reply)))

    async def lease_get(
        self, doc_id: str, field: str, lease: bytes, call: CallOptions | None = None
    ) -> RingLeaseRead:
        """Reads the messages a lease still holds, so a client that lost the reply of a claim can
        recover them. ``found`` is False when the lease is gone; then claim again."""
        encode_string_id(doc_id)
        held = lease_copy(lease)
        reply = await self.keyed(
            call, lambda info: lease_get_request(info, self.where, doc_id, field, held)
        )
        return lease_read_of(reply)
