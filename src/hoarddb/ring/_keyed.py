# SPDX-License-Identifier: Apache-2.0
"""RING_KEYED: the payload of every call that names one document. It is a 20-byte prologue, a class
byte, the 40-byte header and the form of the class, all binary and big endian, so the layout is
written by hand from the wire module and held to the frozen rows of ring-inputs.json byte for byte.

This codec writes the document writes (insert, update, upsert, delete), the store verb, the four
lease writes (claim, ack, release, extend), and the reads of one document, one page of a store
field, a store field's count, a lease, one element by key, named fields and an aggregate. It also
writes a RING_BATCH of 1 to 255 of those writes. Nearest is a later unit's and is refused by name.
One definition of a well-formed request serves the writer and the reader: what the reader accepts
writes back to the same bytes.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Final, cast

from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._canonical import (
    check_field_names,
    document_problem,
    elements_of,
    non_canonical_problem,
)
from hoarddb.ring._constants import LIMIT, READ_CLASS, TRAILER, WRITE_CLASS
from hoarddb.ring._options import (
    RingReadOptions,
    check_read_options,
    decode_ring_read_options,
    encode_ring_read_options,
    is_empty_read_options,
)
from hoarddb.ring._primitives import (
    Header,
    Prologue,
    as_bytes,
    as_int,
    decode_prologue,
    encode_header,
    encode_prologue,
    encoded_component_width,
    utf8,
)
from hoarddb.ring._refusal import (
    as_wire_refusal,
    refuse_bytes,
    refuse_request,
    wire_refusal_of,
)

HEADER_LEN: Final = LIMIT["HeaderLen"]
PROLOGUE_LEN: Final = LIMIT["RingPrologueLen"]
MAX_ID: Final = LIMIT["MaxEncodedID"]
MAX_KEY: Final = LIMIT["MaxVerbKeyBytes"]
MAX_PEEK: Final = LIMIT["MaxPeek"]
# The most elements a store list page holds. The wire module holds this bound outside the
# generated table.
MAX_STORE_PAGE: Final = 1000
MAX_AFTER: Final = LIMIT["MaxAfter"]
MAX_FRAME: Final = LIMIT["MaxSubScanBody"]
MAX_GUARD: Final = LIMIT["MaxGuardTerms"]
MAX_VERB_ARG: Final = LIMIT["MaxVerbArgBytes"]
VERB_ARG_DEPTH: Final = LIMIT["VerbArgDepth"]
# The longest aggregate path: its length is one byte.
AGGREGATE_PATH_MAX: Final = 255
AGGREGATE_MAX_LIMIT: Final = LIMIT["AggregateMaxLimit"]
INT64_MAX: Final = 2**63 - 1

INSERT: Final = WRITE_CLASS["OpInsert"]
UPDATE: Final = WRITE_CLASS["OpUpdate"]
UPSERT: Final = WRITE_CLASS["OpUpsert"]
DELETE: Final = WRITE_CLASS["OpDelete"]
STORE_VERB: Final = WRITE_CLASS["OpStoreVerb"]
CLAIM: Final = WRITE_CLASS["OpClaim"]
ACK: Final = WRITE_CLASS["OpAck"]
RELEASE: Final = WRITE_CLASS["OpRelease"]
EXTEND: Final = WRITE_CLASS["OpExtend"]
GET: Final = READ_CLASS["RingClassGet"]
PEEK: Final = READ_CLASS["RingClassPeek"]
STORE_LIST: Final = READ_CLASS["RingClassStoreList"]
STORE_COUNT: Final = READ_CLASS["RingClassStoreCount"]
LEASE_GET: Final = READ_CLASS["RingClassLeaseGet"]
STORE_GET: Final = READ_CLASS["RingClassStoreGet"]
GET_FIELDS: Final = READ_CLASS["RingClassGetFields"]
AGGREGATE: Final = READ_CLASS["RingClassAggregate"]
LEASE_LEN: Final = 16
# The most messages one claim leases: its count is two bytes.
MAX_CLAIM: Final = 0xFFFF
VERB_POP: Final = 2
VERB_PUSH_MANY: Final = 6
VERB_PUT_MANY: Final = 7
# The most elements one push many or put many carries; the owner's own constant is in
# server-limits.json.
MAX_MANY_ELEMENTS: Final = LIMIT["MaxManyElements"]
# The most operations one RING_BATCH frame carries: each is numbered in one byte.
MAX_BATCH_OPS: Final = LIMIT["MaxBatchOps"]
VERB_FIRST: Final = 1
VERB_LAST: Final = 7
UPDATE_RENAME_TO: Final = 9
UPDATE_LAST: Final = 9
RETURN_AFTER: Final = 1
RETURN_BEFORE: Final = 2
GUARD_FIRST_FIELD: Final = 2

# The classes this driver writes; nearest is a later unit's.
WRITTEN_WRITES: Final = (INSERT, UPDATE, UPSERT, DELETE, STORE_VERB, CLAIM, ACK, RELEASE, EXTEND)
WRITTEN_READS: Final = (
    GET,
    PEEK,
    STORE_LIST,
    STORE_COUNT,
    LEASE_GET,
    STORE_GET,
    GET_FIELDS,
    AGGREGATE,
)
# The writes that name one store field and carry no document, value or verb.
LEASE_WRITES: Final = (CLAIM, ACK, RELEASE, EXTEND)


@dataclass(slots=True)
class RingFieldEntry:
    """One field entry of a write. Which members a class reads: insert and upsert ``field_id`` and
    ``value``; update also ``update_op`` (1 to 9); a store verb ``field_id``, ``verb`` (1 to 7) and
    ``value`` (the argument). A value is a typed value (its type byte, then the BSON bytes), or a
    store verb's argument document."""

    field_id: int
    update_op: int | None = None
    verb: int | None = None
    value: bytes | None = None


@dataclass(slots=True)
class RingGuardTerm:
    """One equality of a guard: the stored value of the field must equal ``value``, a typed
    value."""

    field_id: int
    value: bytes


@dataclass(slots=True)
class RingKeyedTarget:
    """What every keyed request names about the bucket it was formed against and the document it
    is for. ``encoded_id`` is the id in its key-component encoding: for a string, the tag 0x50, the
    text with each zero as 00 FF, then 00 00."""

    bucket_id: int
    decl_version: int
    schema_seen: int
    encoded_id: bytes


@dataclass(slots=True)
class RingWrite(RingKeyedTarget):
    """A write class and its form. ``klass`` is 0x01 insert, 0x02 update, 0x03 upsert, 0x04 delete,
    0x05 store verb, 0x06 claim, 0x07 ack, 0x08 release or 0x09 extend (the four lease writes name
    one store field in ``fields`` and carry ``count``, ``lease`` and ``until`` as listed below).
    ``id_value`` is the id as a typed value (insert and upsert only); ``guard`` holds equalities
    the stored document must satisfy before the write applies (update and delete only), ascending
    field ids from 2; ``return_mode`` is 0 none, 1 the document after, 2 the document before
    (update and delete only; a delete cannot return after)."""

    klass: int = 0
    id_value: bytes | None = None
    fields: list[RingFieldEntry] | None = None
    guard: list[RingGuardTerm] | None = None
    return_mode: int | None = None
    # A claim's count (1 to 65535).
    count: int | None = None
    # The 16-byte lease id of an ack, a release and an extend.
    lease: bytes | None = None
    # An extend's new lifetime in milliseconds, from now.
    until: int | None = None


@dataclass(slots=True)
class RingAggregateRead:
    """The kind and the element paths of an aggregate read: kind 0 describe, 1 sum, 2 sum by or 3
    count by. ``field`` is the summed path of a sum or a sum by; ``by`` the grouping path of a sum
    by or a count by. A path is at most 255 bytes of text and empty when the kind takes none."""

    kind: int = 0
    field: str = ""
    by: str = ""


@dataclass(slots=True)
class RingRead(RingKeyedTarget):
    """A read class and its form. Members a class does not use are left out, and one given is
    refused: get (nothing more), peek (``field_id``, ``limit`` 1 to 100), store list (``field_id``,
    ``limit`` 1 to 1000, ``after``), store count (``field_id``), lease_get (``field_id``,
    ``lease``), store get (``field_id``, ``key``), get_fields (``field_names``, 1 to 64 scalar
    fields besides _id_). ``klass`` is 0x81 get, 0x82 peek, 0x83 store list, 0x84 store count, 0x87
    lease_get, 0x88 store get or 0x89 get_fields. ``options`` ride
    after a get, a store list and a get_fields."""

    klass: int = 0
    field_id: int | None = None
    limit: int | None = None
    # The store list cursor, exclusive; left out for the first page.
    after: bytes | None = None
    # The element key of a hash or btree store, or the entry id of a heap.
    key: str | None = None
    field_names: list[str] | None = None
    options: RingReadOptions | None = None
    # The 16-byte lease id of a lease_get.
    lease: bytes | None = None
    # The maintained aggregate an aggregate read names.
    aggregate: RingAggregateRead | None = None


@dataclass(slots=True)
class RingKeyedRequest:
    """One RING_KEYED payload: a prologue and exactly one of a write and a read."""

    prologue: Prologue
    write: RingWrite | None = None
    read: RingRead | None = None


def _hex_byte(number: int) -> str:
    return f"0x{number:02x}"


def _class_refusal(klass: object) -> InvalidArgumentError:
    shown = _hex_byte(klass) if isinstance(klass, int) else repr(klass)
    return refuse_request(
        f"request class {shown} is neither a write (0x01 to 0x09) nor a read "
        "(0x81 to 0x84, 0x87 to 0x8B). Send a class from one of those ranges"
    )


def _is_known_class(klass: int) -> bool:
    return (
        INSERT <= klass <= WRITE_CLASS["OpExtend"]
        or GET <= klass <= STORE_COUNT
        or READ_CLASS["RingClassLeaseGet"] <= klass <= READ_CLASS["RingClassAggregate"]
    )


def _not_written_yet(klass: int) -> InvalidArgumentError:
    written = ", ".join(_hex_byte(number) for number in (*WRITTEN_WRITES, *WRITTEN_READS))
    return refuse_request(
        f"this driver does not write class {_hex_byte(klass)} yet. The classes it writes are "
        f"{written}"
    )


def _check_class(klass: object, written: tuple[int, ...]) -> None:
    whole = as_int(klass)
    if whole is None or not _is_known_class(whole):
        raise _class_refusal(klass)
    if whole not in written:
        raise _not_written_yet(whole)


def _check_encoded_id(encoded_id: object) -> None:
    """The id in its key-component encoding, 1 to 1024 bytes, one whole component of any of the
    seven tags."""
    raw = as_bytes(encoded_id)
    if raw is None or len(raw) == 0 or len(raw) > MAX_ID:
        shown = "not bytes" if raw is None else str(len(raw))
        raise refuse_request(f"document id encoding is {shown} bytes, want 1 to {MAX_ID}")
    try:
        width = encoded_component_width(raw)
    except ProtocolError as refusal:
        raise refuse_request(
            f"document id encoding is not an EncodeComponent value: {refusal.message}"
        ) from None
    if width != len(raw):
        raise refuse_request(
            f"document id encoding is {len(raw)} bytes but its component is {width}"
        )


def _with_length(data: bytes | None) -> bytes:
    """[length:4 BE][bytes]."""
    body = data or b""
    return struct.pack(">I", len(body)) + body


_ZERO_CLOCK: Final = bytes(8)


def _u16(number: int) -> bytes:
    return struct.pack(">H", number)


# ---- writes ------------------------------------------------------------------------------------


def _many_refusal(verb: int, count: int, size: int) -> InvalidArgumentError:
    """The many-element refusals, in the words the server's edge gives them, so both say the same
    of the same list."""
    name = "push many" if verb == VERB_PUSH_MANY else "put many"
    if count == 0:
        return refuse_request(
            f"{name} takes 1 to {MAX_MANY_ELEMENTS} elements and this one has none. Send at least "
            "one element, or leave the call out"
        )
    return refuse_request(
        f"{name} takes 1 to {MAX_MANY_ELEMENTS} elements and an arg of at most {MAX_VERB_ARG} "
        f"bytes in one call, and this one has {count} elements in {size} bytes. Split the "
        f"elements into calls of at most {MAX_MANY_ELEMENTS} elements and 1 MiB each; the "
        "elements of one call are written together or not at all"
    )


def _check_many_count(verb: int, arg: bytes) -> None:
    """The edge's count of a many-element argument: its one member holds a list of 1 to 1000
    items. The items' layout is the owner's to check, so a document of any other shape passes."""
    members = elements_of(arg, "the arg")
    if len(members) != 1:
        return
    only = members[0]
    if only.type == 0x0A:
        raise _many_refusal(verb, 0, len(arg))
    if only.type != 0x04:
        return
    count = len(elements_of(arg[only.start : only.start + only.width], "the list"))
    if count == 0 or count > MAX_MANY_ELEMENTS:
        raise _many_refusal(verb, count, len(arg))


def _check_verb_arg(verb: int, arg: bytes) -> None:
    """The store verb argument rule that needs no store type: a pop may send none, any other verb
    one BSON document of at most 1 MiB that re-encodes to the same bytes, and a push many or put
    many carries 1 to 1000 elements."""
    if verb == VERB_POP and len(arg) == 0:
        return
    if len(arg) == 0:
        raise refuse_request(
            f"store verb {verb} needs a BSON arg and this one is empty. Send the arg document of "
            "the verb, for example {v: <element>} for a push or {k: <key>, v: <element>} for a put"
        )
    if len(arg) > MAX_VERB_ARG:
        raise refuse_request(
            f"the arg is {len(arg)} bytes and at most {MAX_VERB_ARG} bytes are taken"
        )
    problem = document_problem(arg, VERB_ARG_DEPTH)
    if problem is not None:
        raise refuse_request(f"the arg is not a valid BSON document: {problem}")
    layout = non_canonical_problem(arg)
    if layout is not None:
        raise refuse_request(
            f"the arg is not one canonical BSON document ({layout}). Send arrays whose elements "
            "are named 0, 1, 2 in order"
        )
    if verb in (VERB_PUSH_MANY, VERB_PUT_MANY):
        _check_many_count(verb, arg)


def _check_guard(write: RingWrite) -> None:
    guard = write.guard or []
    mode = write.return_mode or 0
    if not guard and mode == 0:
        return
    if write.klass not in (UPDATE, DELETE):
        raise refuse_request(
            f"operation class {_hex_byte(write.klass)} takes no guard and no return; both belong "
            "to UPDATE and DELETE only. Drop the guard and the return mode"
        )
    if as_int(mode) is None or mode < 0 or mode > RETURN_BEFORE:
        raise refuse_request(f"return mode {mode!r} is not one of 0 none, 1 after or 2 before")
    if write.klass == DELETE and mode == RETURN_AFTER:
        raise refuse_request(
            "DELETE cannot return the document after it is gone; use return before to get the "
            "document as it was"
        )
    if len(guard) > MAX_GUARD:
        raise refuse_request(
            f"guard has {len(guard)} terms, more than the {MAX_GUARD} a guard may name"
        )
    previous = 0
    for index, term in enumerate(guard):
        field_id = as_int(term.field_id)
        if field_id is None or field_id < GUARD_FIRST_FIELD or field_id > 0xFFFF:
            raise refuse_request(
                f"guard names field id {term.field_id!r}; ids 0 and 1 are reserved, so guards name "
                f"fields from id {GUARD_FIRST_FIELD}"
            )
        if index > 0 and field_id <= previous:
            raise refuse_request(
                f"guard field id {field_id} follows {previous}; guard terms ascend by field id "
                "with no repeats"
            )
        value = as_bytes(term.value)
        if value is None or len(value) == 0:
            raise refuse_request(
                f"guard field {field_id} has no value; a value is its type byte then the BSON bytes"
            )
        previous = field_id


def _check_field_entry(klass: int, field: RingFieldEntry) -> None:
    uses_op = klass == UPDATE
    uses_verb = klass == STORE_VERB
    uses_value = klass in (INSERT, UPSERT, UPDATE, STORE_VERB)
    value_length = len(field.value or b"")
    if not uses_op and field.update_op is not None:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not use an update code on field "
            f"{field.field_id}"
        )
    if not uses_verb and field.verb is not None:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not use a store verb on field "
            f"{field.field_id}"
        )
    if not uses_value and value_length != 0:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not carry a value on field {field.field_id}"
        )
    if klass in (INSERT, UPSERT):
        if value_length == 0:
            raise refuse_request(
                f"field {field.field_id} has no value; a value is its type byte then the BSON bytes"
            )
    elif klass == UPDATE:
        code = field.update_op or 0
        if as_int(code) is None or code < 1 or code > UPDATE_LAST:
            raise refuse_request(
                f"field {field.field_id} has update code {_hex_byte(code)}, want 0x01 to 0x09"
            )
        if code == UPDATE_RENAME_TO and value_length != 2:
            raise refuse_request(
                f"field {field.field_id} renames to a 2-byte field id, got {value_length} bytes"
            )
    elif klass == STORE_VERB:
        verb = field.verb or 0
        if as_int(verb) is None or verb < VERB_FIRST or verb > VERB_LAST:
            raise refuse_request(
                f"field {field.field_id} has store verb {verb!r}, want 1 push, 2 pop, 3 take, "
                "4 put, 5 inc, 6 push many or 7 put many"
            )
        _check_verb_arg(verb, field.value or b"")


def _check_write_fields(write: RingWrite) -> None:
    fields = write.fields or []
    if write.klass == DELETE:
        if fields:
            raise refuse_request(f"DELETE carries no fields, got {len(fields)}")
        return
    if write.klass in (STORE_VERB, *LEASE_WRITES) and len(fields) != 1:
        raise refuse_request(
            f"operation class {_hex_byte(write.klass)} names exactly one store field, "
            f"got {len(fields)}"
        )
    if len(fields) > 0xFFFF:
        raise refuse_request(
            f"operation class {_hex_byte(write.klass)} carries {len(fields)} fields, more than "
            "the 65535 a field count can hold"
        )
    seen: set[int] = set()
    for field in fields:
        field_id = as_int(field.field_id)
        if field_id is None or field_id < 1 or field_id > 0xFFFF:
            raise refuse_request(
                "field id 0 is never allocated; fields are named by id from 1 to 65535"
            )
        if field_id in seen:
            raise refuse_request(
                f"field id {field_id} appears twice; an operation carries one entry per field id, "
                "so combine them into one"
            )
        seen.add(field_id)
        _check_field_entry(write.klass, field)


def _check_write(write: RingWrite) -> None:
    """The one definition of a well-formed write, shared by the writer and the reader."""
    _check_class(write.klass, WRITTEN_WRITES)
    _check_encoded_id(write.encoded_id)
    uses_id = write.klass in (INSERT, UPSERT)
    if uses_id:
        if not write.id_value:
            raise refuse_request(
                f"operation class {_hex_byte(write.klass)} needs a non-empty id value"
            )
    elif write.id_value:
        raise refuse_request(
            f"operation class {_hex_byte(write.klass)} does not carry an id value; drop id_value"
        )
    _check_guard(write)
    _check_write_fields(write)
    _check_lease_members(write)


def _check_lease_members(write: RingWrite) -> None:
    """The members only the lease writes carry: a claim its count, an ack, a release and an extend
    their lease, an extend its deadline."""
    klass = write.klass
    if klass == CLAIM:
        count = as_int(write.count)
        if count is None or count < 1 or count > MAX_CLAIM:
            raise refuse_request(
                f"a claim asks for count {write.count or 0!r}; it must be 1 to {MAX_CLAIM}"
            )
    elif write.count is not None:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not use a count; only a claim has one. "
            "Drop count"
        )
    if klass in (ACK, RELEASE, EXTEND):
        lease = as_bytes(write.lease)
        if lease is None or len(lease) != LEASE_LEN:
            shown = "missing" if lease is None else f"{len(lease)} bytes"
            raise refuse_request(
                f"operation class {_hex_byte(klass)} names the {LEASE_LEN}-byte lease id a claim "
                f"returned and this one is {shown}. Send the lease of the claim's result"
            )
    elif write.lease is not None:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not name a lease; only an ack, a release "
            "and an extend do. Drop the lease"
        )
    if klass == EXTEND:
        until = as_int(write.until)
        if until is None or until < 1 or until > INT64_MAX:
            raise refuse_request(
                "an extend needs until, how long the lease lasts from now in milliseconds, as a "
                f"whole number above 0; this one is {write.until!r}"
            )
    elif write.until is not None:
        raise refuse_request(
            f"operation class {_hex_byte(klass)} does not use until; only an extend has a "
            "deadline. Drop until"
        )


def _trailer_of(write: RingWrite) -> bytes:
    guard = write.guard or []
    trailer = ((write.return_mode or 0) << TRAILER["return_shift"]) | (
        TRAILER["guard_bit"] if guard else 0
    )
    if not guard:
        return bytes([trailer])
    terms = b"".join(_u16(term.field_id) + _with_length(term.value) for term in guard)
    return bytes([trailer, len(guard)]) + terms


def _header_of(target: RingKeyedTarget) -> bytes:
    return encode_header(Header(target.bucket_id, target.decl_version, target.schema_seen))


def _encode_write_body(write: RingWrite) -> bytes:
    """[class][header:40][form] of one write."""
    _check_write(write)
    parts = [bytes([write.klass]), _header_of(write), write.encoded_id]
    fields = write.fields or []
    if write.klass in (INSERT, UPSERT):
        parts += [_with_length(write.id_value), _u16(len(fields))]
        for field in fields:
            parts += [_u16(field.field_id), _with_length(field.value)]
    elif write.klass == UPDATE:
        parts.append(_u16(len(fields)))
        for field in fields:
            parts += [
                bytes([field.update_op or 0]),
                _u16(field.field_id),
                _with_length(field.value),
            ]
        parts.append(_trailer_of(write))
    elif write.klass == DELETE:
        parts.append(_trailer_of(write))
    elif write.klass == CLAIM:
        # The owner stamps the clock and the nonce; a client sends zeros.
        parts += [_u16(fields[0].field_id), _u16(write.count or 0), _ZERO_CLOCK, bytes(LEASE_LEN)]
    elif write.klass in (ACK, RELEASE):
        parts += [_u16(fields[0].field_id), write.lease or b"", _ZERO_CLOCK]
    elif write.klass == EXTEND:
        parts += [
            _u16(fields[0].field_id),
            write.lease or b"",
            _ZERO_CLOCK,
            struct.pack(">Q", write.until or 0),
        ]
    else:
        only = fields[0]
        parts += [_u16(only.field_id), bytes([only.verb or 0]), _with_length(only.value)]
    return b"".join(parts)


# ---- reads -------------------------------------------------------------------------------------


def _limit_name(klass: int) -> str:
    return "count" if klass == PEEK else "limit"


def _check_aggregate(read: RingRead) -> None:
    """The kinds and the paths an aggregate read names; the owner refuses the same mismatches
    with its own text."""
    aggregate = read.aggregate
    if aggregate is None:
        raise refuse_request(
            "an aggregate read names a kind and this one has none. Send 0 (describe), 1 (sum), "
            "2 (sum by) or 3 (count by)"
        )
    if aggregate.kind not in (0, 1, 2, 3):
        raise refuse_request(
            f"an aggregate read names kind {aggregate.kind!r}; send 0 (describe), 1 (sum), "
            "2 (sum by) or 3 (count by)"
        )
    for path in (aggregate.field, aggregate.by):
        raw = utf8(path)
        if raw is None or len(raw) > AGGREGATE_PATH_MAX:
            raise refuse_request(f"an aggregate path is at most {AGGREGATE_PATH_MAX} bytes of text")
    if aggregate.kind == 0 and (aggregate.field or aggregate.by):
        raise refuse_request("a describe names no field or by; drop them")
    if aggregate.kind in (1, 2) and aggregate.field == "":
        raise refuse_request("a sum names the element field to sum; send its path")
    if aggregate.kind in (2, 3) and aggregate.by == "":
        raise refuse_request("a by form names the element field to group by; send its path")
    if (aggregate.kind == 1 and aggregate.by) or (aggregate.kind == 3 and aggregate.field):
        raise refuse_request(
            "this aggregate kind takes no such path; a sum has no by and a count by has no field"
        )


def _check_aggregate_page(read: RingRead) -> None:
    """A by page's limit is 0 (the server's default of 100) to 10000, and its cursor at most the
    wire's."""
    limit = as_int(0 if read.limit is None else read.limit)
    if limit is None or limit < 0 or limit > AGGREGATE_MAX_LIMIT:
        raise refuse_request(
            f"an aggregate page asks for limit {read.limit}; ask for 0 (the default 100) to "
            f"{AGGREGATE_MAX_LIMIT}"
        )
    if read.after is not None and len(read.after) > MAX_AFTER:
        raise refuse_request(
            f"the aggregate cursor is {len(read.after)} bytes and at most {MAX_AFTER} are taken"
        )


def _check_read(read: RingRead) -> None:
    """The one definition of a well-formed read, shared by the writer and the reader."""
    _check_class(read.klass, WRITTEN_READS)
    _check_encoded_id(read.encoded_id)
    klass = read.klass
    uses_names = klass == GET_FIELDS
    uses_field = klass != GET and not uses_names
    uses_limit = klass in (PEEK, STORE_LIST)
    uses_key = klass == STORE_GET
    uses_lease = klass == LEASE_GET
    carries_options = klass in (GET, STORE_LIST, GET_FIELDS)
    if klass != AGGREGATE and read.aggregate is not None:
        raise refuse_request(
            f"read class {_hex_byte(klass)} names no aggregate; drop it (only an aggregate read, "
            f"{_hex_byte(AGGREGATE)}, carries one)"
        )
    if uses_names:
        check_field_names("fields", read.field_names if read.field_names is not None else [])
        if read.field_id is not None:
            raise refuse_request(
                "a get_fields names scalar fields in fields and no store field; "
                f"drop field id {read.field_id}"
            )
    elif read.field_names is not None:
        raise refuse_request(
            f"read class {_hex_byte(klass)} names no scalar fields to return; drop fields "
            "(only a get_fields, 0x89, carries them)"
        )
    if uses_field:
        field_id = as_int(read.field_id)
        if field_id is None or field_id < 1 or field_id > 0xFFFF:
            raise refuse_request(
                f"read class {_hex_byte(klass)} names a store field and field id "
                f"{read.field_id or 0!r} is never allocated; send the field's id from 1"
            )
    elif not uses_names and read.field_id is not None:
        raise refuse_request(f"a document get names no store field; drop field id {read.field_id}")
    if uses_lease:
        lease = as_bytes(read.lease)
        if lease is None or len(lease) != LEASE_LEN:
            shown = "missing" if lease is None else f"{len(lease)} bytes"
            raise refuse_request(
                f"a lease_get names the {LEASE_LEN}-byte lease id a claim returned and this one "
                f"is {shown}. Send the lease of the claim's result"
            )
        if not any(lease):
            raise refuse_request(
                "a lease_get names the lease id of a claim and this one is all zeros, which is "
                "what a claim returns when the field had nothing to lease. There is nothing to "
                "lease and nothing to read; claim first and send the lease of its result"
            )
    elif read.lease is not None:
        raise refuse_request(
            f"read class {_hex_byte(klass)} names no lease; drop the lease id (only a lease_get, "
            f"{_hex_byte(LEASE_GET)}, carries one)"
        )
    if uses_key:
        _check_store_key(read.key)
    elif read.key is not None:
        raise refuse_request(
            f"read class {_hex_byte(klass)} names no element key; drop {read.key!r} "
            "(only a store_get, 0x88, carries one)"
        )
    if uses_limit:
        top = MAX_PEEK if klass == PEEK else MAX_STORE_PAGE
        limit = as_int(read.limit)
        if limit is None or limit < 1 or limit > top:
            raise refuse_request(
                f"read class {_hex_byte(klass)} asks for {_limit_name(klass)} {read.limit or 0!r} "
                f"and it must be 1 to {top}"
            )
    elif klass == AGGREGATE:
        _check_aggregate(read)
        _check_aggregate_page(read)
    elif read.limit is not None:
        raise refuse_request(
            f"read class {_hex_byte(klass)} takes no count or limit; drop {read.limit}"
        )
    if klass not in (STORE_LIST, AGGREGATE) and read.after:
        raise refuse_request(
            f"read class {_hex_byte(klass)} takes no cursor; only a store list and an aggregate "
            "page do"
        )
    if read.after is not None and len(read.after) > MAX_AFTER:
        raise refuse_request(
            f"the store list cursor is {len(read.after)} bytes and at most {MAX_AFTER} are taken"
        )
    if not carries_options and not is_empty_read_options(read.options):
        raise refuse_request(
            f"read class {_hex_byte(klass)} takes no options; drop local and expand "
            "(only get 0x81, store list 0x83 and get_fields 0x89 carry them)"
        )
    if read.options is not None:
        check_read_options(read.options)


def _check_store_key(key: object) -> None:
    raw = utf8(key)
    if raw is None:
        if isinstance(key, str):
            raise refuse_request(
                "the store_get key is not valid UTF-8. Send a key and an entry id as text; "
                "encode binary values as hex or base64 first"
            )
        raise refuse_request(
            "a store_get names the element key (a hashStore or btreeStore) or entry id "
            f"(a heapStore) to read and this one is missing; it must be 1 to {MAX_KEY} bytes"
        )
    if len(raw) < 1 or len(raw) > MAX_KEY:
        raise refuse_request(
            "a store_get names the element key (a hashStore or btreeStore) or entry id "
            f"(a heapStore) to read and this one is {len(raw)} bytes; it must be 1 to {MAX_KEY}"
        )


def encode_ring_read(read: RingRead) -> bytes:
    """[class][header:40][form][options trailer] of one read: the body a get-many carries per
    key."""
    _check_read(read)
    parts = [bytes([read.klass]), _header_of(read), read.encoded_id]
    if read.klass == GET_FIELDS:
        names = read.field_names or []
        parts.append(bytes([len(names)]))
        for name in names:
            raw = name.encode("utf-8")
            parts += [bytes([len(raw)]), raw]
    elif read.klass != GET:
        parts.append(_u16(read.field_id or 0))
        if read.klass == LEASE_GET:
            parts.append(read.lease or b"")
        elif read.klass == STORE_GET:
            key = (read.key or "").encode("utf-8")
            parts += [_u16(len(key)), key]
        elif read.klass == PEEK:
            parts.append(_u16(read.limit or 0))
        elif read.klass == STORE_LIST:
            after = read.after or b""
            parts += [_u16(read.limit or 0), _u16(len(after)), after]
        elif read.klass == AGGREGATE:
            aggregate = cast("RingAggregateRead", read.aggregate)
            field = aggregate.field.encode("utf-8")
            by = aggregate.by.encode("utf-8")
            after = read.after or b""
            parts += [
                bytes([aggregate.kind, len(field)]),
                field,
                bytes([len(by)]),
                by,
                _u16(read.limit or 0),
                _u16(len(after)),
                after,
            ]
    parts.append(encode_ring_read_options(read.options))
    return b"".join(parts)


def encode_ring_keyed(request: RingKeyedRequest) -> bytes:
    """The RING_KEYED payload of a request: the prologue, then the class byte, the 40-byte header
    and the form of the class. It refuses what decode_ring_keyed would not accept, before any byte
    is sent."""
    if request.write is not None and request.read is not None:
        raise refuse_request(
            "a request is a read or a write, not both: read is set and the write class is "
            f"{_hex_byte(request.write.klass)}"
        )
    if request.write is not None:
        body = _encode_write_body(request.write)
    elif request.read is not None:
        body = encode_ring_read(request.read)
    else:
        raise refuse_request("a request names a write or a read and this one names neither")
    if PROLOGUE_LEN + len(body) > MAX_FRAME:
        raise refuse_request(
            f"a keyed request would be {PROLOGUE_LEN + len(body)} bytes and a frame holds at most "
            f"{MAX_FRAME}"
        )
    return encode_prologue(request.prologue) + body


# ---- reading -----------------------------------------------------------------------------------


class _Cursor:
    def __init__(self, data: bytes, start: int) -> None:
        self.data = data
        self.at = start

    @property
    def remaining(self) -> int:
        return len(self.data) - self.at

    def take(self, count: int, what: str) -> bytes:
        if count > self.remaining:
            raise refuse_bytes(
                f"operation body is truncated: {what} needs {count} bytes, {self.remaining} remain"
            )
        taken = self.data[self.at : self.at + count]
        self.at += count
        return taken

    def byte(self, what: str) -> int:
        return self.take(1, what)[0]

    def u16(self, what: str) -> int:
        return int(struct.unpack(">H", self.take(2, what))[0])

    def u32(self, what: str) -> int:
        return int(struct.unpack(">I", self.take(4, what))[0])

    def length_prefixed(self, what: str) -> bytes:
        """[length:4 BE][bytes]; an empty one is no bytes."""
        return self.take(self.u32(f"{what} length"), what)

    def rest(self) -> bytes:
        return self.data[self.at :]


def _decode_target(cursor: _Cursor) -> tuple[int, int, int, bytes]:
    header = cursor.take(HEADER_LEN, "payload header")
    bucket_id, decl_version, schema_seen = struct.unpack_from(">QQQ", header, 0)
    if decl_version > INT64_MAX or schema_seen > INT64_MAX:
        raise refuse_bytes("the header carries a version above the int64 range")
    if any(header[24:40]):
        raise refuse_bytes(
            "a client request carries prevEnd; only the ordering node sets it. Send 0:0"
        )
    width = encoded_component_width(cursor.rest())
    return bucket_id, decl_version, schema_seen, cursor.take(width, "document id encoding")


def _decode_trailer(cursor: _Cursor, write: RingWrite) -> None:
    """The trailer byte that ends an update and a delete, and the guard it announces."""
    trailer = cursor.byte("trailer")
    known = TRAILER["guard_bit"] | TRAILER["return_mask"]
    if trailer & ~known:
        raise refuse_bytes(
            f"operation trailer {_hex_byte(trailer)} sets a bit this driver does not know; the "
            "body is from a newer build, so it is refused rather than read as today's"
        )
    mode = (trailer & TRAILER["return_mask"]) >> TRAILER["return_shift"]
    if mode != 0:
        write.return_mode = mode
    if not trailer & TRAILER["guard_bit"]:
        return
    count = cursor.byte("guard count")
    if count == 0 or count > MAX_GUARD:
        raise refuse_bytes(f"guard has {count} terms, want 1 to {MAX_GUARD}")
    write.guard = []
    for _ in range(count):
        field_id = cursor.u16("guard field id")
        write.guard.append(RingGuardTerm(field_id, cursor.length_prefixed("guard value")))


def _decode_lease(klass: int, cursor: _Cursor, write: RingWrite) -> None:
    """The form of a claim, an ack, a release and an extend. The owner's clock, and a claim's
    nonce, must be the zeros a client sends."""
    write.fields = [RingFieldEntry(cursor.u16("field id"))]
    if klass == CLAIM:
        write.count = cursor.u16("count")
    else:
        write.lease = cursor.take(LEASE_LEN, "lease id")
    clock = cursor.take(8, "clock")
    nonce = cursor.take(LEASE_LEN, "nonce") if klass == CLAIM else b""
    if any(clock) or any(nonce):
        raise refuse_bytes(
            "a client request carries the owner's clock or nonce; only the owner stamps them. "
            "Send zeros"
        )
    if klass == EXTEND:
        write.until = int(struct.unpack(">Q", cursor.take(8, "until"))[0])


def _decode_write(klass: int, cursor: _Cursor, *, at_end: bool = True) -> RingWrite:
    if klass not in WRITTEN_WRITES:
        raise wire_refusal_of(_not_written_yet(klass))
    bucket_id, decl_version, schema_seen, encoded_id = _decode_target(cursor)
    write = RingWrite(bucket_id, decl_version, schema_seen, encoded_id, klass=klass)
    if klass in (INSERT, UPSERT):
        write.id_value = cursor.length_prefixed("id value")
        count = cursor.u16("field count")
        if count * 6 > cursor.remaining:
            raise refuse_bytes(
                f"field count {count} cannot fit in the {cursor.remaining} bytes that remain"
            )
        write.fields = []
        for _ in range(count):
            field_id = cursor.u16("field id")
            write.fields.append(
                RingFieldEntry(field_id, value=cursor.length_prefixed("field value"))
            )
    elif klass == UPDATE:
        count = cursor.u16("operation count")
        if count * 7 > cursor.remaining:
            raise refuse_bytes(
                f"operation count {count} cannot fit in the {cursor.remaining} bytes that remain"
            )
        write.fields = []
        for _ in range(count):
            update_op = cursor.byte("update code")
            field_id = cursor.u16("field id")
            write.fields.append(
                RingFieldEntry(
                    field_id, update_op=update_op, value=cursor.length_prefixed("field value")
                )
            )
        _decode_trailer(cursor, write)
    elif klass == DELETE:
        _decode_trailer(cursor, write)
    elif klass in LEASE_WRITES:
        _decode_lease(klass, cursor, write)
    else:
        field_id = cursor.u16("field id")
        verb = cursor.byte("verb")
        write.fields = [
            RingFieldEntry(field_id, verb=verb, value=cursor.length_prefixed("verb argument"))
        ]
    if at_end and cursor.remaining != 0:
        raise refuse_bytes(f"operation body has {cursor.remaining} bytes after its last field")
    as_wire_refusal(lambda: _check_write(write))
    return write


def _decode_names(cursor: _Cursor) -> list[str]:
    if cursor.remaining < 1:
        raise refuse_bytes(
            "a get_fields needs a 1-byte count of the names in fields after the document id and "
            f"no bytes remain. Send 1 to {LIMIT['MaxFields']} field names"
        )
    count = cursor.byte("field name count")
    names: list[str] = []
    while len(names) < count:
        if cursor.remaining < 1:
            raise refuse_bytes(
                f"a get_fields says {count} names in fields and the bytes end after {len(names)}. "
                "Send each name as a 1-byte length and the name"
            )
        length = cursor.byte("field name length")
        if length > cursor.remaining:
            raise refuse_bytes(
                f"a name in fields claims {length} bytes and {cursor.remaining} remain"
            )
        try:
            names.append(cursor.take(length, "field name").decode("utf-8"))
        except UnicodeDecodeError:
            raise refuse_bytes(
                "a name in fields is not valid UTF-8. Send field names as text"
            ) from None
    return names


def _decode_read(klass: int, cursor: _Cursor) -> RingRead:
    if klass not in WRITTEN_READS:
        raise wire_refusal_of(_not_written_yet(klass))
    bucket_id, decl_version, schema_seen, encoded_id = _decode_target(cursor)
    read = RingRead(bucket_id, decl_version, schema_seen, encoded_id, klass=klass)
    if klass == GET_FIELDS:
        read.field_names = _decode_names(cursor)
    if klass not in (GET, GET_FIELDS):
        if cursor.remaining < 2:
            raise refuse_bytes(
                f"read class {_hex_byte(klass)} needs a 2-byte field id and {cursor.remaining} "
                "bytes remain"
            )
        read.field_id = cursor.u16("field id")
    if klass == LEASE_GET:
        if cursor.remaining < LEASE_LEN:
            raise refuse_bytes(
                f"a lease_get needs the {LEASE_LEN}-byte lease id a claim returned after the "
                f"field id and {cursor.remaining} bytes remain. Send the lease of the claim's "
                "result"
            )
        read.lease = cursor.take(LEASE_LEN, "lease id")
    if klass == STORE_GET:
        if cursor.remaining < 2:
            raise refuse_bytes(
                "a store_get needs a 2-byte key length after the field id and "
                f"{cursor.remaining} bytes remain"
            )
        length = cursor.u16("key length")
        if length > cursor.remaining:
            raise refuse_bytes(
                f"the store_get key claims {length} bytes and {cursor.remaining} remain"
            )
        try:
            read.key = cursor.take(length, "key").decode("utf-8")
        except UnicodeDecodeError:
            raise refuse_bytes("the store_get key is not valid UTF-8") from None
    if klass in (PEEK, STORE_LIST):
        if cursor.remaining < 2:
            raise refuse_bytes(
                f"read class {_hex_byte(klass)} needs a 2-byte {_limit_name(klass)} and "
                f"{cursor.remaining} bytes remain"
            )
        read.limit = cursor.u16("limit")
    if klass == STORE_LIST:
        if cursor.remaining < 2:
            raise refuse_bytes(
                f"a store list needs a 2-byte cursor length and {cursor.remaining} bytes remain"
            )
        length = cursor.u16("cursor length")
        if length > cursor.remaining:
            raise refuse_bytes(
                f"the store list cursor claims {length} bytes and {cursor.remaining} remain"
            )
        if length > 0:
            read.after = cursor.take(length, "cursor")
    if klass == AGGREGATE:
        read.aggregate, read.limit, read.after = _decode_aggregate(cursor)
    if klass in (GET, STORE_LIST, GET_FIELDS):
        options, used = decode_ring_read_options(cursor.rest())
        cursor.take(used, "options trailer")
        if used > 0:
            read.options = options
    if cursor.remaining != 0:
        raise refuse_bytes(
            f"read class {_hex_byte(klass)} has {cursor.remaining} bytes after its last field"
        )
    as_wire_refusal(lambda: _check_read(read))
    return read


def decode_ring_keyed(payload: bytes) -> RingKeyedRequest:
    """Reads a RING_KEYED payload written by encode_ring_keyed. Every length is checked against the
    bytes left before anything is taken, bytes after the last member are refused, and what it
    accepts writes back to the same bytes."""
    if len(payload) > MAX_FRAME:
        raise refuse_bytes(
            f"a keyed request is {len(payload)} bytes and a frame holds at most {MAX_FRAME}"
        )
    if len(payload) < PROLOGUE_LEN:
        raise refuse_bytes(
            f"a keyed request starts with a {PROLOGUE_LEN}-byte client prologue and this one is "
            f"{len(payload)} bytes"
        )
    request = RingKeyedRequest(prologue=decode_prologue(payload))
    if len(payload) == PROLOGUE_LEN:
        raise refuse_bytes("a keyed request has a prologue and no class byte")
    klass = payload[PROLOGUE_LEN]
    cursor = _Cursor(payload, PROLOGUE_LEN + 1)
    if not _is_known_class(klass):
        raise wire_refusal_of(_class_refusal(klass))
    if klass >= GET:
        request.read = _decode_read(klass, cursor)
    else:
        request.write = _decode_write(klass, cursor)
    if cursor.remaining != 0:
        raise refuse_bytes(f"operation body has {cursor.remaining} bytes after its last field")
    return request


def decode_ring_read(body: bytes) -> RingRead:
    """Reads one read body: [class][header:40][form][options trailer], the unit a get-many carries
    per key, with nothing after it. What it accepts writes back to the same bytes through
    encode_ring_read."""
    if len(body) == 0:
        raise refuse_bytes("a read body is empty: it starts with its class byte")
    klass = body[0]
    if klass < GET or not _is_known_class(klass):
        raise wire_refusal_of(_class_refusal(klass))
    return _decode_read(klass, _Cursor(body, 1))


def _decode_aggregate(cursor: _Cursor) -> tuple[RingAggregateRead, int, bytes | None]:
    """Reads [kind:1][field length:1][field][by length:1][by][limit:2][cursor length:2][cursor]
    after the field id of an aggregate read."""
    if cursor.remaining < 2:
        raise refuse_bytes(
            "an aggregate read needs a 1-byte kind and a 1-byte field length after the field id "
            f"and {cursor.remaining} bytes remain"
        )
    kind = cursor.byte("aggregate kind")
    paths: list[str] = []
    for what in ("field", "by"):
        if cursor.remaining < 1:
            raise refuse_bytes(
                f"an aggregate read needs a 1-byte {what} length and {cursor.remaining} bytes "
                "remain"
            )
        length = cursor.byte(f"{what} length")
        if length > cursor.remaining:
            raise refuse_bytes(
                f"the aggregate {what} claims {length} bytes and {cursor.remaining} remain"
            )
        try:
            paths.append(cursor.take(length, f"aggregate {what}").decode("utf-8"))
        except UnicodeDecodeError:
            raise refuse_bytes(f"the aggregate {what} is not valid UTF-8") from None
    if cursor.remaining < 4:
        raise refuse_bytes(
            "an aggregate read needs a 2-byte limit and a 2-byte cursor length and "
            f"{cursor.remaining} bytes remain"
        )
    limit = cursor.u16("aggregate limit")
    length = cursor.u16("aggregate cursor length")
    if length > cursor.remaining:
        raise refuse_bytes(
            f"the aggregate cursor claims {length} bytes and {cursor.remaining} remain"
        )
    return (
        RingAggregateRead(kind=kind, field=paths[0], by=paths[1]),
        limit,
        (cursor.take(length, "aggregate cursor") if length else None),
    )


@dataclass(slots=True)
class BatchRequest:
    """One RING_BATCH payload: the client prologue once and 1 to 255 write operations, each the
    class byte, the 40-byte header and the form the keyed write carries."""

    prologue: Prologue
    ops: list[RingWrite]


def encode_ring_batch(request: BatchRequest) -> bytes:
    """The RING_BATCH payload of ``request``: the prologue, a count byte, then each write. It
    refuses the batch the wire would refuse (no operation, more than 255, a class that is not a
    write, a frame over the limit) before any byte is sent."""
    if not request.ops:
        raise refuse_request(
            "a batch carries at least one operation and this one has none. Nothing was sent; "
            "queue one to 255 write operations, or send a read on its own"
        )
    if len(request.ops) > MAX_BATCH_OPS:
        raise refuse_request(
            f"a batch carries at most {MAX_BATCH_OPS} operations and this one has "
            f"{len(request.ops)}. Send it as several frames"
        )
    parts = [encode_prologue(request.prologue), bytes([len(request.ops)])]
    size = PROLOGUE_LEN + 1
    for index, op in enumerate(request.ops):
        try:
            body = _encode_write_body(op)
        except InvalidArgumentError as refusal:
            raise refuse_request(f"operation {index} of the batch: {refusal.message}") from None
        parts.append(body)
        size += len(body)
        if size > MAX_FRAME:
            raise refuse_request(
                f"the batch is over {MAX_FRAME} bytes at operation {index} and a frame holds at "
                "most that. Send it as several smaller batches"
            )
    return b"".join(parts)


def decode_ring_batch(payload: bytes) -> BatchRequest:
    """Reads a RING_BATCH payload written by encode_ring_batch: the prologue, the operation count,
    then each write. Every length is checked against the bytes left, and what it accepts writes
    back to the same bytes."""
    if len(payload) < PROLOGUE_LEN + 1:
        raise refuse_bytes(
            "a batch starts with a 20-byte prologue, a count byte and at least one operation, and "
            f"this one is {len(payload)} bytes"
        )
    if len(payload) > MAX_FRAME:
        raise refuse_bytes(f"a batch is {len(payload)} bytes and a frame holds at most {MAX_FRAME}")
    request = BatchRequest(prologue=decode_prologue(payload), ops=[])
    cursor = _Cursor(payload, PROLOGUE_LEN)
    count = cursor.byte("operation count")
    if count == 0:
        raise refuse_bytes(
            "a batch carries 1 to 255 operations and this one says 0. Queue a write, or send a "
            "read on its own"
        )
    for index in range(count):
        klass = cursor.byte(f"operation {index} class")
        if klass < INSERT or klass > EXTEND:
            raise refuse_bytes(
                f"operation {index} of the batch is class {_hex_byte(klass)} and a batch carries "
                "writes only (0x01 to 0x09). Send a read on its own"
            )
        request.ops.append(_decode_write(klass, cursor, at_end=False))
    if cursor.remaining != 0:
        raise refuse_bytes(
            f"the batch has {cursor.remaining} bytes after its last of {count} operations"
        )
    return request
