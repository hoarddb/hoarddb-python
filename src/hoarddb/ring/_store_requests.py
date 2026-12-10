# SPDX-License-Identifier: Apache-2.0
"""The keyed requests of the store verbs (push, push_heap, put, inc, pop, pop_n, take): the
argument document each verb sends, the checks that save a round trip, and the declared types each
verb works on. The server stays the authority and refuses a mismatch with its own text; the check
here names the field and the call that does fit."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final, cast

from hoarddb.errors import InvalidArgumentError
from hoarddb.ring._canonical import document_problem, write_canonical
from hoarddb.ring._constants import LIMIT, VERB, WRITE_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._document_requests import NO_PROLOGUE
from hoarddb.ring._fields import store_field
from hoarddb.ring._keyed import RingFieldEntry, RingKeyedRequest, RingWrite
from hoarddb.ring._primitives import as_int, encode_string_id, utf8
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._values import DecimalValue, typed_value

# The longest key or entry id, in bytes (the corpus's limits.max_verb_key_bytes).
MAX_KEY_BYTES: Final = 1024
# The most elements one pop takes.
MAX_POP: Final = 100
# The most elements one many-element call carries, and the most argument bytes.
MAX_MANY: Final = LIMIT["MaxManyElements"]
MAX_VERB_ARG: Final = LIMIT["MaxVerbArgBytes"]
# The nesting an element document may use; the server reads the same depth.
_ELEMENT_DEPTH: Final = 100
_INT64_MAX: Final = 2**63 - 1
_INT64_MIN: Final = -(2**63)


@dataclass(frozen=True, slots=True)
class VerbCall:
    """A store verb and, when the client knows them, the declared store types it works on."""

    verb: int
    types: tuple[str, ...] | None = None
    # The call that does fit, for the refusal text.
    fix: str = ""


PUSH_QUEUE: Final = VerbCall(
    VERB["VerbPush"],
    ("fifoStore", "lifoStore"),
    "push appends to a fifoStore or lifoStore field; use push_heap for a heapStore field",
)
PUSH_HEAP: Final = VerbCall(
    VERB["VerbPush"],
    ("heapStore",),
    "push_heap adds to a heapStore field; Use push for a fifoStore or lifoStore field",
)
PUT: Final = VerbCall(VERB["VerbPut"])
INC: Final = VerbCall(VERB["VerbInc"])
POP: Final = VerbCall(VERB["VerbPop"])
TAKE: Final = VerbCall(VERB["VerbTake"])
PUSH_MANY_QUEUE: Final = VerbCall(
    VERB["VerbPushMany"],
    ("fifoStore", "lifoStore"),
    "push_many appends to a fifoStore or lifoStore field; use push_heap_many for a heapStore "
    "field and put_many for a hashStore or btreeStore field",
)
PUSH_MANY_HEAP: Final = VerbCall(
    VERB["VerbPushMany"],
    ("heapStore",),
    "push_heap_many adds to a heapStore field; use push_many for a fifoStore or lifoStore field "
    "and put_many for a hashStore or btreeStore field",
)
PUT_MANY: Final = VerbCall(
    VERB["VerbPutMany"],
    ("hashStore", "btreeStore"),
    "put_many stores into a hashStore or btreeStore field; use push_many for a fifoStore or "
    "lifoStore field and push_heap_many for a heapStore field",
)


@dataclass(frozen=True, slots=True)
class HeapEntry:
    """One entry of a ``push_heap_many``: the element (a BSON document) under its entry id and
    priority."""

    entry_id: str
    priority: int
    element: object


@dataclass(frozen=True, slots=True)
class KeyedEntry:
    """One element of a ``put_many``: the element (a BSON document) under its key."""

    key: str
    element: object


def store_verb_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    field: str,
    call: VerbCall,
    argument: bytes | None,
) -> RingKeyedRequest:
    """The request of one store verb on a store field of document ``doc_id``; ``argument`` is the
    verb's BSON argument, or None for a pop."""
    declared = store_field(info, where, field)
    if call.types is not None and declared.type not in call.types:
        raise refuse_request(
            f"{field} is a {declared.type}, not a {' or '.join(call.types)} (bucket {where}). "
            f"{call.fix}".strip()
        )
    write = RingWrite(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=WRITE_CLASS["OpStoreVerb"],
        fields=[RingFieldEntry(declared.id, verb=call.verb, value=argument)],
    )
    return RingKeyedRequest(NO_PROLOGUE, write=write)


def element_bytes(element: object) -> bytes:
    """The bytes of an element: a mapping written as a document, or the bytes of one the caller
    already has."""
    if isinstance(element, bytes | bytearray):
        raw = bytes(element)
        problem = document_problem(raw, _ELEMENT_DEPTH)
        if problem is not None:
            raise refuse_request(
                f"an element is one BSON document, and these bytes are not one: {problem}"
            )
        return raw
    if not isinstance(element, Mapping):
        shown = "an array" if isinstance(element, list | tuple) else type(element).__name__
        raise refuse_request(
            "an element is a document: send a mapping, or the bytes of a BSON document, "
            f"not {shown}"
        )
    return typed_value("object", cast("Mapping[str, Any]", element), "element")[1:]


def check_key(what: str, field: str, key: object) -> None:
    """A key or an entry id: 1 to 1024 bytes of text."""
    raw = utf8(key)
    length = -1 if raw is None else len(raw)
    if length < 1 or length > MAX_KEY_BYTES:
        detail = " and valid UTF-8" if length < 0 else f" and this one is {length}"
        raise refuse_request(
            f'a {what} of field "{field}" is text of 1 to {MAX_KEY_BYTES} bytes{detail}'
        )


def push_argument(element: object) -> bytes:
    """The argument of a push."""
    return write_canonical("ElementArgDoc", {"v": element_bytes(element)})


def heap_push_argument(field: str, entry_id: str, priority: object, element: object) -> bytes:
    """The argument of a push to a heap: an entry id, an int64 priority and the element."""
    check_key("entry id", field, entry_id)
    whole = heap_priority(priority)
    return write_canonical(
        "HeapPushArgDoc", {"p": whole, "e": entry_id, "v": element_bytes(element)}
    )


def heap_priority(priority: object) -> int:
    """A heap priority: one whole int64 from -2^63+1 to 2^63-1, all of them but the lowest."""
    whole = as_int(priority)
    if whole is None or whole <= _INT64_MIN or whole > _INT64_MAX:
        raise refuse_request(
            "a heap priority is a whole number from -2^63+1 to 2^63-1, and this one is "
            f"{priority!r}"
        )
    return whole


def _many_element(verb: str, list_name: str, index: int, element: object) -> bytes:
    """The bytes of element ``index``, or the refusal that names its place in the list."""
    try:
        return element_bytes(element)
    except InvalidArgumentError as refusal:
        raise _many_element_refusal(verb, list_name, index, refusal.message) from None


def _many_element_refusal(
    verb: str, list_name: str, index: int, reason: str
) -> InvalidArgumentError:
    return refuse_request(
        f"{verb}: element {index} ({list_name}[{index}]): {reason}. Nothing was written: no "
        f"element of this call is stored. Fix element {index} and send the whole call again"
    )


def _check_many_count(verb: str, count: int) -> None:
    """The count of a many-element call: 1 to 1000, refused before an element is read."""
    if count == 0:
        raise refuse_request(
            f"{verb} takes 1 to {MAX_MANY} elements and this one has none. Nothing was written. "
            "Send at least one element, or leave the call out"
        )
    if count > MAX_MANY:
        raise refuse_request(
            f"{verb} takes 1 to {MAX_MANY} elements in one call, and this one has {count} "
            f"elements. Nothing was written. Split the elements into calls of at most {MAX_MANY} "
            "each; the elements of one call are written together or not at all"
        )


def _check_many_bounds(verb: str, count: int, size: int) -> None:
    """The bounds of a many-element call's argument: 1 to 1000 elements and at most 1 MiB."""
    if count > MAX_MANY or size > MAX_VERB_ARG:
        raise refuse_request(
            f"{verb} takes 1 to {MAX_MANY} elements and an arg of at most {MAX_VERB_ARG} bytes "
            f"in one call, and this one has {count} elements in {size} bytes. Nothing was "
            f"written. Split the elements into calls of at most {MAX_MANY} elements and 1 MiB "
            "each; the elements of one call are written together or not at all"
        )


def push_many_argument(elements: Sequence[object]) -> bytes:
    """The {vs: [...]} argument of a push_many: 1 to 1000 elements, each one BSON document, in
    list order."""
    _check_many_count("push many", len(elements))
    vs = [
        _many_element("push many", "vs", index, element) for index, element in enumerate(elements)
    ]
    argument = write_canonical("ElementsArgDoc", {"vs": vs})
    _check_many_bounds("push many", len(elements), len(argument))
    return argument


def push_heap_many_argument(entries: Sequence[HeapEntry]) -> bytes:
    """The {es: [{p, e, v}, ...]} argument of a push_heap_many: each entry is what push_heap
    takes."""
    _check_many_count("push many", len(entries))
    es: list[dict[str, Any]] = []
    for index, entry in enumerate(entries):
        try:
            priority = heap_priority(entry.priority)
            check_key("entry id", "es", entry.entry_id)
        except InvalidArgumentError as refusal:
            raise _many_element_refusal("push many", "es", index, refusal.message) from None
        es.append(
            {
                "p": priority,
                "e": entry.entry_id,
                "v": _many_element("push many", "es", index, entry.element),
            }
        )
    argument = write_canonical("HeapElementsArgDoc", {"es": es})
    _check_many_bounds("push many", len(entries), len(argument))
    return argument


def put_many_argument(entries: Sequence[KeyedEntry]) -> bytes:
    """The {kvs: [{k, v}, ...]} argument of a put_many: each entry is what put takes."""
    _check_many_count("put many", len(entries))
    kvs: list[dict[str, Any]] = []
    for index, entry in enumerate(entries):
        try:
            check_key("key", "kvs", entry.key)
        except InvalidArgumentError as refusal:
            raise _many_element_refusal("put many", "kvs", index, refusal.message) from None
        kvs.append({"k": entry.key, "v": _many_element("put many", "kvs", index, entry.element)})
    argument = write_canonical("KeyedElementsArgDoc", {"kvs": kvs})
    _check_many_bounds("put many", len(entries), len(argument))
    return argument


def put_argument(field: str, key: str, element: object) -> bytes:
    """The argument of a put."""
    check_key("key", field, key)
    return write_canonical("PutArgDoc", {"k": key, "v": element_bytes(element)})


def take_argument(field: str, key: str) -> bytes:
    """The argument of a take."""
    check_key("key", field, key)
    return write_canonical("TakeKeyArgDoc", {"k": key})


def pop_argument(count: object) -> bytes:
    """The argument of a pop of several elements."""
    number = as_int(count)
    if number is None or number < 1 or number > MAX_POP:
        raise refuse_request(f"pop_n asks for {count!r} elements; ask for 1 to {MAX_POP}")
    return write_canonical("PopArgDoc", {"n": number})


def _increments_document(increments: Mapping[str, Any]) -> bytes:
    """The increments document of an inc: the paths in byte order, so one call has one byte form,
    each with a number the owner can add."""
    if not increments:
        raise refuse_request(
            "inc names no path; send at least one dotted path and the amount to add"
        )
    body = bytearray()
    for path in sorted(increments, key=lambda text: text.encode("utf-8", "surrogatepass")):
        amount = increments[path]
        numeric = (isinstance(amount, int) and not isinstance(amount, bool)) or (
            isinstance(amount, float) and amount - amount == 0
        )
        if not numeric:
            kind = (
                "a decimal"
                if isinstance(amount, Decimal | DecimalValue)
                else f"not a number ({type(amount).__name__})"
            )
            raise refuse_request(
                f'the amount for "{path}" is {kind}. inc takes numbers; a decimal is refused, '
                "store money in integer minor units"
            )
        if "\0" in path or path == "":
            raise refuse_request(
                f"an inc path is text with no zero byte and at least one character, and this one "
                f"is {path!r}"
            )
        typed = typed_value("number", amount, path)
        body += typed[:1] + path.encode("utf-8") + b"\x00" + typed[1:]
    return (len(body) + 5).to_bytes(4, "little") + bytes(body) + b"\x00"


def inc_argument(
    field: str, key: str, increments: Mapping[str, Any], *, return_after: bool
) -> bytes:
    """The argument of an inc, asking for the element after the add when ``return_after``."""
    check_key("key", field, key)
    return write_canonical(
        "IncArgDoc",
        {"k": key, "v": _increments_document(increments), "r": True if return_after else None},
    )
