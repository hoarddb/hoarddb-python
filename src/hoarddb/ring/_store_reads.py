# SPDX-License-Identifier: Apache-2.0
"""The reads of one store field and of one document's named fields: the keyed requests they send
and the pages they answer. The keyed codec writes the bytes; this module builds the request from the
bucket's header and turns the reply into what a caller reads. The Go driver's docs.go (GetFields,
GetExpanded), stores.go (PeekKeyed, StoreGet, StoreList, StoreListExpanded, StoreCount) and
aggregate.go are the reference."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Final

from hoarddb._bson import deserialize
from hoarddb.ring._canonical import check_field_names
from hoarddb.ring._constants import AGGREGATE_KIND, LIMIT, READ_CLASS
from hoarddb.ring._describe import RingBucketInfo, is_store_type
from hoarddb.ring._document_requests import NO_PROLOGUE
from hoarddb.ring._fields import store_field
from hoarddb.ring._keyed import RingAggregateRead, RingKeyedRequest, RingRead
from hoarddb.ring._options import RingExpandSpec, RingReadOptions, check_read_options
from hoarddb.ring._primitives import encode_string_id
from hoarddb.ring._refusal import refuse_bytes, refuse_request
from hoarddb.ring._reply import RingReply

# The page a store list asks for when the caller names no limit.
DEFAULT_PAGE_LIMIT: Final = LIMIT["DefaultPageLimit"]
# The most elements one store list page holds.
MAX_PAGE_LIMIT: Final = 1000
# The most elements one peek reads.
MAX_PEEK: Final = LIMIT["MaxPeek"]
# The most values one aggregate page asks for.
MAX_AGGREGATE_LIMIT: Final = LIMIT["AggregateMaxLimit"]
# The longest key or entry id of a store read.
MAX_KEY_BYTES: Final = LIMIT["MaxVerbKeyBytes"]

DESCRIBE: Final = AGGREGATE_KIND["AggregateReadDescribe"]
SUM: Final = AGGREGATE_KIND["AggregateReadSum"]
SUM_BY: Final = AGGREGATE_KIND["AggregateReadSumBy"]
COUNT_BY: Final = AGGREGATE_KIND["AggregateReadCountBy"]

_STORE_GET: Final = READ_CLASS["RingClassStoreGet"]
_STORE_LIST: Final = READ_CLASS["RingClassStoreList"]
_STORE_COUNT: Final = READ_CLASS["RingClassStoreCount"]
_PEEK: Final = READ_CLASS["RingClassPeek"]
_GET_FIELDS: Final = READ_CLASS["RingClassGetFields"]


@dataclass(slots=True)
class RingElementPage:
    """One page of a store field: the elements, the keys a hash or btree store carries, the
    priorities a heap carries, and the cursor to the next page."""

    elements: list[bytes] = field(default_factory=list[bytes])
    # The element keys of a hashStore or btreeStore, or the entry ids of a heapStore, one per
    # element; empty for a fifoStore or lifoStore.
    keys: list[str] = field(default_factory=list[str])
    # The priorities of a heapStore's elements, in the order of ``keys``.
    priorities: list[int] = field(default_factory=list[int])
    # Whether another page follows; pass ``cursor`` back to read it.
    more: bool = False
    cursor: bytes | None = None
    # The far documents an expanded page read, row for row; None when the read asked for none.
    expanded: list[bytes] | None = None
    # ``local`` or ``owner`` for an expanded page: which copy answered.
    served: str | None = None


@dataclass(slots=True)
class RingAggregatePage:
    """One page of a store aggregate: the document the owner answered and, for a by form, whether
    more values follow."""

    # The BSON document: ``{sum}``, ``{values: [...]}`` or ``{aggregates: [...]}``.
    document: bytes
    more: bool = False
    cursor: bytes | None = None


@dataclass(slots=True)
class RingExpandedDocument:
    """A document read with the documents its fields point at: the document and the expansion
    document (one member per expanded field)."""

    document: bytes
    # None when the read asked for no expansion.
    expanded: bytes | None = None


def element_page_of(reply: RingReply) -> RingElementPage:
    """The page a reply carries. Empty lists, not None, for a page with nothing on it."""
    page = RingElementPage(
        elements=list(reply.elements or []),
        keys=list(reply.keys or []),
        priorities=list(reply.priorities or []),
        more=reply.more is True,
        cursor=reply.cursor,
    )
    if reply.expanded:
        page.expanded = list(reply.expanded)
    if reply.served_from is not None:
        page.served = reply.served_from
    return page


def aggregate_page_of(reply: RingReply, field: str) -> RingAggregatePage:
    """The page an aggregate reply carries: the document, and for a by form the cursor."""
    if not reply.aggregate:
        raise refuse_bytes(
            f"the server answered an aggregate read of {field} without a document. Check that "
            "the aggregate is declared on the field when the bucket is created"
        )
    return RingAggregatePage(document=reply.aggregate, more=reply.more is True, cursor=reply.cursor)


def sum_of(reply: RingReply, field: str) -> int | float:
    """The number a sum answers, or the refusal that names the field."""
    document = aggregate_page_of(reply, field).document
    value = deserialize(document).get("sum")
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise refuse_bytes(
            f"the sum answer of {field} carries no number. Declare the aggregate as a sum of an "
            "int or a double element field when the bucket is created"
        )
    return value


def options_of(expand: list[RingExpandSpec] | None, local: bool) -> RingReadOptions | None:
    """The options a read's trailer carries, or None when it asks for neither local nor an
    expansion. The cap of 8 expanded fields is checked here, before anything is sent."""
    if not local and not expand:
        return None
    options = RingReadOptions(local=True if local else None, expand=expand or None)
    check_read_options(options)
    return options


def _store_read(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    klass: int,
    fill: Callable[[RingRead], None],
) -> RingKeyedRequest:
    """A read of one store field, served with the header it was built from."""
    declared = store_field(info, where, field)
    read = RingRead(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=klass,
        field_id=declared.id,
    )
    fill(read)
    return RingKeyedRequest(NO_PROLOGUE, read=read)


def page_limit(limit: object) -> int:
    """A store list page's limit: 0 means the default 100, and the ceiling is 1000."""
    wanted = DEFAULT_PAGE_LIMIT if limit == 0 else limit
    if (
        isinstance(wanted, bool)
        or not isinstance(wanted, int)
        or wanted < 1
        or wanted > MAX_PAGE_LIMIT
    ):
        raise refuse_request(
            f"store_list asks for {limit!r} elements; ask for 0 (the default 100) to "
            f"{MAX_PAGE_LIMIT}"
        )
    return wanted


def peek_keyed_request(
    info: RingBucketInfo, where: str, doc_id: str, field: str, count: object
) -> RingKeyedRequest:
    """A peek of up to ``count`` elements (1 to 100), next first, without removing them."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 1 or count > MAX_PEEK:
        raise refuse_request(
            f"peek asks for {count!r} elements; ask for 1 to {MAX_PEEK} (to read more, page with "
            "store_list)"
        )
    return _store_read(
        info,
        where,
        doc_id,
        field,
        _PEEK,
        lambda read: setattr(read, "limit", count),
    )


def store_get_request(
    info: RingBucketInfo, where: str, doc_id: str, field: str, key: object
) -> RingKeyedRequest:
    """One element by key, or by entry id in a heap."""
    if not isinstance(key, str) or not key:
        raise refuse_request(
            f'store_get of field "{field}" reads a key of 1 to {MAX_KEY_BYTES} bytes and this one '
            f"is {0 if isinstance(key, str) else 'missing'}"
        )
    if len(key.encode("utf-8")) > MAX_KEY_BYTES:
        raise refuse_request(
            f'store_get of field "{field}" reads a key of 1 to {MAX_KEY_BYTES} bytes and this one '
            f"is {len(key.encode('utf-8'))}"
        )
    return _store_read(
        info, where, doc_id, field, _STORE_GET, lambda read: setattr(read, "key", key)
    )


def store_list_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    limit: object,
    after: bytes | None,
) -> RingKeyedRequest:
    """One page of a store field: ``limit`` 0 means the default 100."""

    def fill(read: RingRead) -> None:
        read.limit = page_limit(limit)
        if after is not None:
            read.after = after

    return _store_read(info, where, doc_id, field, _STORE_LIST, fill)


def store_list_expanded_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    limit: object,
    after: bytes | None,
    expand: list[RingExpandSpec] | None,
    local: bool,
) -> RingKeyedRequest:
    """One page of a store field with the far documents its element keys name."""
    options = options_of(expand, local)

    def fill(read: RingRead) -> None:
        read.limit = page_limit(limit)
        if after is not None:
            read.after = after
        if options is not None:
            read.options = options

    return _store_read(info, where, doc_id, field, _STORE_LIST, fill)


def store_count_request(
    info: RingBucketInfo, where: str, doc_id: str, field: str
) -> RingKeyedRequest:
    """How many elements a store field holds."""
    return _store_read(info, where, doc_id, field, _STORE_COUNT, lambda read: None)


def store_count_of(reply: RingReply, field: str) -> int:
    """How many elements a store holds, or the refusal that names a reply with no count."""
    if reply.count is None:
        raise refuse_bytes(f"the server answered a store count of {field} without a count")
    return reply.count


def aggregate_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    aggregate: RingAggregateRead,
    limit: object,
    after: bytes | None,
) -> RingKeyedRequest:
    """One page of a maintained aggregate of a store field."""
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 0
        or limit > MAX_AGGREGATE_LIMIT
    ):
        raise refuse_request(
            f"an aggregate page asks for limit {limit!r}; ask for 0 (the default 100) to "
            f"{MAX_AGGREGATE_LIMIT}"
        )

    def fill(read: RingRead) -> None:
        read.aggregate = aggregate
        read.limit = limit
        if after is not None:
            read.after = after

    return _store_read(info, where, doc_id, field, READ_CLASS["RingClassAggregate"], fill)


def sum_request(
    info: RingBucketInfo, where: str, doc_id: str, field: str, element_field: str
) -> RingKeyedRequest:
    """The sum of ``element_field`` over a store field, 0 for an empty one."""
    return aggregate_request(
        info, where, doc_id, field, RingAggregateRead(SUM, element_field, ""), 0, None
    )


def sum_by_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    element_field: str,
    by: str,
    limit: object,
    after: bytes | None,
) -> RingKeyedRequest:
    """The sums of ``element_field`` per value of ``by``, in by order."""
    return aggregate_request(
        info, where, doc_id, field, RingAggregateRead(SUM_BY, element_field, by), limit, after
    )


def count_by_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    by: str,
    limit: object,
    after: bytes | None,
) -> RingKeyedRequest:
    """The element counts per value of ``by``, in by order."""
    return aggregate_request(
        info, where, doc_id, field, RingAggregateRead(COUNT_BY, "", by), limit, after
    )


def describe_store_request(
    info: RingBucketInfo, where: str, doc_id: str, field: str
) -> RingKeyedRequest:
    """Every aggregate a store field keeps and its current value."""
    return aggregate_request(
        info, where, doc_id, field, RingAggregateRead(DESCRIBE, "", ""), 0, None
    )


def get_fields_request(
    info: RingBucketInfo, where: str, doc_id: str, fields: list[str]
) -> RingKeyedRequest:
    """A get_fields of the named scalars of a document."""
    check_field_names("fields", fields)
    read = RingRead(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=_GET_FIELDS,
        field_names=list(fields),
    )
    return RingKeyedRequest(NO_PROLOGUE, read=read)


def every_scalar(info: RingBucketInfo) -> list[str]:
    """Every declared scalar of a bucket, in field order: no ``_id_``, no store."""
    return [
        declared.name
        for declared in info.fields
        if declared.name != "_id_" and not is_store_type(declared.type)
    ]


def get_expanded_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    fields: list[str] | None,
    expand: list[RingExpandSpec] | None,
    local: bool,
) -> RingKeyedRequest:
    """The id-directed read of one document, with the far documents ``expand`` names; ``fields``
    None returns every declared scalar."""
    names = every_scalar(info) if fields is None else list(fields)
    check_field_names("fields", names)
    options = options_of(expand, local)
    read = RingRead(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=_GET_FIELDS,
        field_names=names,
    )
    if options is not None:
        read.options = options
    return RingKeyedRequest(NO_PROLOGUE, read=read)
