# SPDX-License-Identifier: Apache-2.0
"""The RING_REPLY document: the success answer to every ring request. Every member is optional and
an absent member means "not part of this answer"; a present zero (copies_confirmed 0, found false,
count 0) is written and means what it says. It is read by the member table, strictly for the shape
and leniently for one thing: a top-level member this reader does not know is skipped, so a server
one version ahead can add one. The meaning of the members that go together (a guard that did not
hold, keys that run beside elements, a nearest's counts) is checked here and not left to the
caller.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, fields
from typing import Any, Final

from hoarddb.errors import ProtocolError
from hoarddb.ring._canonical import TypedBytes, document_problem, elements_of, read_canonical
from hoarddb.ring._constants import DOCUMENTS, LIMIT, WORDS
from hoarddb.ring._error_frame import RingErrorFrame, decode_ring_error_frame
from hoarddb.ring._primitives import read_uvarint, utf8
from hoarddb.ring._refusal import refuse_bytes

MAX_NODE_TEXT: Final = LIMIT["MaxNodeText"]
MAX_KEY: Final = LIMIT["MaxVerbKeyBytes"]
MAX_AFTER: Final = LIMIT["MaxAfter"]
MAX_ID: Final = LIMIT["MaxEncodedID"]
SLOTS: Final = LIMIT["Slots"]
LEASE_LEN: Final = 16
# The nesting an id value may use; the rest of the reply is flat.
DEPTH: Final = 4
INT64_MAX: Final = 2**63 - 1
UINT64_MAX: Final = 2**64 - 1

MAX_ANSWERS: Final = LIMIT["MaxBatchOps"]
BATCH_OK: Final = "ok"
BATCH_PARTIAL: Final = "partial"
# The members that may sit beside a batch's outcome and answers.
BATCH_MEMBERS: Final = ("outcome", "answers", "epoch", "state_seq")

OUTCOMES: Final = tuple(WORDS["write_outcome"].values())

# The members that mark a document as another kind of body, not a reply.
FOREIGN_MEMBERS: Final = (("cmd",), ("code", "message"))

_POSITION: Final = re.compile(r"^(0|[1-9][0-9]*):(0|[1-9][0-9]*)$")


@dataclass(frozen=True, slots=True)
class RingPosition:
    """The position of an applied record in the log of one slot and database: its epoch and
    sequence."""

    epoch: int
    seq: int


@dataclass(frozen=True, slots=True)
class RingListEntry:
    """One document of a list page: its slot, its encoded id and its BSON body."""

    slot: int
    encoded_id: bytes
    body: bytes


@dataclass(slots=True)
class RingReply:
    """A RING_REPLY. A member the answer does not carry is None. The fields run in the order of
    the wire's member table, and carry the wire's names."""

    # applied, applied_degraded, not_applied or unknown; absent on a read.
    write_outcome: str | None = None
    copies_confirmed: int | None = None
    served_by: str | None = None
    position: RingPosition | None = None
    # The _id_ the insert used, as a type-tagged value.
    id: TypedBytes | None = None
    found: bool | None = None
    # The popped, taken, peeked or claimed elements, or the one a get answers with.
    elements: list[bytes] | None = None
    keys: list[str] | None = None
    priorities: list[int] | None = None
    scores: list[float] | None = None
    scanned: int | None = None
    skipped: int | None = None
    # A list page's records, concatenated; read them with decode_ring_entries.
    entries: bytes | None = None
    lease: bytes | None = None
    count: int | None = None
    more: bool | None = None
    cursor: bytes | None = None
    deduped: bool | None = None
    reason: str | None = None
    guard_field: str | None = None
    document: bytes | None = None
    document_truncated: bool | None = None
    epoch: int | None = None
    state_seq: int | None = None
    # The whole batch's outcome (a RING_BATCH reply).
    outcome: str | None = None
    # A RING_BATCH reply's answers, each exactly one of a reply and an error, undecoded: the batch
    # codec reads them.
    answers: list[Any] | None = None
    expanded: list[bytes] | None = None
    expand_filtered: int | None = None
    # Which copy answered an expanded read: local or owner.
    served_from: str | None = None
    aggregate: bytes | None = None


def _position_of(text: str) -> RingPosition:
    match = _POSITION.match(text)
    if match is None or int(match[1]) > UINT64_MAX or int(match[2]) > UINT64_MAX:
        raise refuse_bytes(
            f'position "{text}" is not epoch:seq in plain decimal, for example 41:98213'
        )
    epoch, seq = int(match[1]), int(match[2])
    if epoch > INT64_MAX:
        raise refuse_bytes(f"position {text} has an epoch above the BSON int64 range")
    return RingPosition(epoch, seq)


def _negative(number: int | None) -> bool:
    return number is not None and number < 0


def _check_reply(reply: RingReply) -> None:
    _check_batch(reply)
    if reply.write_outcome is not None and reply.write_outcome not in OUTCOMES:
        applied, degraded, not_applied, unknown = OUTCOMES
        raise refuse_bytes(
            f'write_outcome "{reply.write_outcome}" is not one of {applied}, {degraded}, '
            f"{not_applied} or {unknown}"
        )
    _check_guard(reply)
    if reply.copies_confirmed is not None and reply.copies_confirmed < 0:
        raise refuse_bytes(
            f"copies_confirmed is {reply.copies_confirmed} and a count of copies is 0 or more"
        )
    if reply.served_by is not None and len(utf8(reply.served_by) or b"") > MAX_NODE_TEXT:
        raise refuse_bytes(
            f"served_by is over {MAX_NODE_TEXT} bytes and a node id is at most {MAX_NODE_TEXT}"
        )
    if reply.id is not None and len(reply.id.data) == 0:
        raise refuse_bytes(f"id has type 0x{reply.id.type:02x} and no value bytes")
    if reply.lease is not None and len(reply.lease) not in (0, LEASE_LEN):
        raise refuse_bytes(
            f"lease is {len(reply.lease)} bytes and a lease id is {LEASE_LEN}: "
            "[deadline:8][nonce:8]"
        )
    if _negative(reply.count):
        raise refuse_bytes(f"count is {reply.count} and a count of elements is 0 or more")
    _check_keys(reply)
    _check_nearest(reply)
    if reply.entries:
        try:
            decode_ring_entries(reply.entries)
        except ProtocolError as refusal:
            raise refuse_bytes(f"entries are not a list page: {refusal.message}") from None
    if reply.cursor is not None and len(reply.cursor) > MAX_AFTER:
        raise refuse_bytes(
            f"cursor is {len(reply.cursor)} bytes and a store list resume point is at most "
            f"{MAX_AFTER}"
        )
    if _negative(reply.epoch):
        raise refuse_bytes(f"epoch is {reply.epoch} and an epoch counts from 0")
    if _negative(reply.state_seq):
        raise refuse_bytes(f"state_seq is {reply.state_seq} and a state sequence counts from 0")
    for index, far in enumerate(reply.expanded or []):
        problem = document_problem(far, 100)
        if problem is not None:
            raise refuse_bytes(f"expanded[{index}] is not a valid BSON document: {problem}")
    if reply.aggregate:
        problem = document_problem(reply.aggregate, 100)
        if problem is not None:
            raise refuse_bytes(f"aggregate is not a valid BSON document: {problem}")
    if reply.expand_filtered is not None and reply.expand_filtered < 0:
        raise refuse_bytes(
            f"expand_filtered is {reply.expand_filtered} and a count of filtered documents is "
            "0 or more"
        )
    if reply.served_from is not None and reply.served_from not in ("local", "owner"):
        raise refuse_bytes(
            f'served_from is "{reply.served_from}" and an expanded read is served by the local '
            'copy or the owner; send "local", "owner" or leave it out'
        )


@dataclass(frozen=True, slots=True)
class RingAnswerReply:
    """An answer of a batch that is the lone reply the operation would have had."""

    reply: RingReply


@dataclass(frozen=True, slots=True)
class RingAnswerError:
    """An answer of a batch that is the error the operation would have had."""

    error: RingErrorFrame


# One answer of a RING_BATCH or RING_GET_MANY reply: the reply the operation would have had alone,
# or the error it would have had.
RingAnswer = RingAnswerReply | RingAnswerError


def _decode_answer(raw: dict[str, Any], index: int) -> RingAnswer:
    body: bytes | None = raw.get("reply")
    failure: bytes | None = raw.get("error")
    try:
        if body is not None and failure is None:
            return RingAnswerReply(_decode_ring_reply_at(body, nested=True))
        if failure is not None and body is None:
            return RingAnswerError(decode_ring_error_frame(failure))
    except ProtocolError as refusal:
        if refusal.message.startswith(f"answer {index} "):
            raise
        raise refuse_bytes(f"answer {index} of the batch reply: {refusal.message}") from None
    raise refuse_bytes(f"answer {index} of a batch reply is a reply or an error, exactly one")


def decode_ring_answers(reply: RingReply) -> list[RingAnswer]:
    """The answers of a batch reply, each read with the decoder of the lone reply or the error it
    is. A reply that carries none has none."""
    return [_decode_answer(raw, index) for index, raw in enumerate(reply.answers or [])]


def _check_batch(reply: RingReply) -> None:
    """Holds the batch members to their one form: an outcome and 1 to 255 answers go together,
    each answer is a reply or an error and never both, no answer is itself a batch, the outcome
    says whether any answer is an error, and only epoch and state_seq sit beside them."""
    raw = reply.answers or []
    if reply.outcome is None and not raw:
        return
    if not raw or len(raw) > MAX_ANSWERS:
        raise refuse_bytes(
            f"a batch reply carries 1 to {MAX_ANSWERS} answers and this one has {len(raw)}"
        )
    answers = decode_ring_answers(reply)
    refused = sum(isinstance(answer, RingAnswerError) for answer in answers)
    want = BATCH_PARTIAL if refused > 0 else BATCH_OK
    if reply.outcome != want:
        raise refuse_bytes(
            f"a batch reply with {len(answers)} answers, {refused} of them errors, has outcome "
            f'"{reply.outcome or ""}", want "{want}"'
        )
    for member in fields(reply):
        if member.name not in BATCH_MEMBERS and getattr(reply, member.name) is not None:
            raise refuse_bytes(
                "a batch reply carries answers, epoch and state_seq and no member of a lone reply"
            )


def _check_guard(reply: RingReply) -> None:
    """A guard that did not hold is a successful reply with no position: reason, guard_field and
    document go together."""
    if reply.write_outcome == "not_applied":
        if reply.reason is None:
            raise refuse_bytes(
                "write_outcome not_applied carries no reason; a guard that did not hold is a "
                "successful reply with no position"
            )
        if reply.position is not None or reply.copies_confirmed is not None:
            raise refuse_bytes(
                "write_outcome not_applied carries a position or copies_confirmed; the owner "
                "refused the write and took no position"
            )
    elif reply.reason is not None:
        raise refuse_bytes(
            f'reason "{reply.reason}" is set on a reply with write_outcome '
            f'"{reply.write_outcome or ""}"; reason goes only with write_outcome not_applied'
        )
    if reply.guard_field is not None:
        if reply.reason is None:
            raise refuse_bytes(
                f'guard_field "{reply.guard_field}" is set with no reason; guard_field goes only '
                "with reason"
            )
        if len(utf8(reply.guard_field) or b"") > MAX_NODE_TEXT:
            raise refuse_bytes(
                f"guard_field is over {MAX_NODE_TEXT} bytes and a field name is at most "
                f"{MAX_NODE_TEXT}"
            )
    if reply.document:
        if reply.write_outcome is None:
            raise refuse_bytes(
                "document is set on a reply with no write_outcome; a document rides only on an "
                "applied, applied_degraded, not_applied or unknown reply"
            )
        problem = document_problem(reply.document, DEPTH)
        if problem is not None:
            raise refuse_bytes(
                f"document is not a valid BSON document: {problem}; it holds the document's "
                "scalar fields with _id_ first"
            )
    if reply.document_truncated is True:
        if reply.deduped is not True:
            raise refuse_bytes(
                "document_truncated is set without deduped; it marks a deduped retry whose "
                "recorded document was too large to repeat, and the caller runs a get"
            )
        if reply.document:
            raise refuse_bytes(
                "document_truncated is set with a document; it carries no document, and the "
                "caller runs a get"
            )


def _check_keys(reply: RingReply) -> None:
    """Keys run beside elements, one per element, 1 to 1024 bytes; priorities run beside keys, a
    heapStore only."""
    keys = reply.keys or []
    elements = reply.elements or []
    if keys and len(keys) != len(elements):
        raise refuse_bytes(
            f"keys has {len(keys)} entries and elements has {len(elements)}; keys is parallel to "
            "elements, one key per element"
        )
    for index, key in enumerate(keys):
        size = len(utf8(key) or b"")
        if size < 1 or size > MAX_KEY:
            raise refuse_bytes(
                f"keys[{index}] is {size} bytes and an element key or entry id is 1 to {MAX_KEY}"
            )
    priorities = reply.priorities or []
    if priorities and len(priorities) != len(keys):
        raise refuse_bytes(
            f"priorities has {len(priorities)} entries and keys has {len(keys)}; priorities is "
            "parallel to keys and only a heapStore sends it"
        )


def _check_nearest(reply: RingReply) -> None:
    """A nearest answers one score per element, with scanned and skipped together."""
    scores = reply.scores or []
    elements = reply.elements or []
    if scores and len(scores) != len(elements):
        raise refuse_bytes(
            f"scores has {len(scores)} entries and elements has {len(elements)}; scores is "
            "parallel to elements, one score per element"
        )
    if (reply.scanned is None) != (reply.skipped is None):
        raise refuse_bytes("scanned and skipped go together: a nearest reply sends both or neither")
    if reply.scanned is not None and reply.scanned < 0:
        raise refuse_bytes(f"scanned is {reply.scanned} and a count of elements is 0 or more")
    if reply.skipped is not None and reply.skipped < 0:
        raise refuse_bytes(f"skipped is {reply.skipped} and a count of elements is 0 or more")
    if scores and reply.scanned is None:
        raise refuse_bytes("scores without scanned and skipped are not a nearest reply")
    if reply.scanned is not None and len(scores) != len(elements):
        raise refuse_bytes(
            f"scores has {len(scores)} entries and elements has {len(elements)}; a nearest reply "
            "sends one score per element"
        )


def decode_ring_entries(blob: bytes) -> list[RingListEntry]:
    """Reads the documents of a list page: [slot:2 BE][uvarint idlen][encoded id][uvarint
    bodylen][body], back to back. Every length is checked against the bytes left, a slot past the
    last, an id of no bytes or over 1024, a length that is not the shortest uvarint and a cut
    record are refused."""
    entries: list[RingListEntry] = []
    at = 0

    def sized(what: str) -> bytes:
        nonlocal at
        length = read_uvarint(blob, at)
        at += length.width
        if length.value > len(blob) - at:
            raise refuse_bytes(
                f"record {len(entries)} has a {what} of {length.value} bytes and "
                f"{len(blob) - at} are left"
            )
        taken = blob[at : at + length.value]
        at += length.value
        return taken

    while at < len(blob):
        if len(blob) - at < 2:
            raise refuse_bytes(f"record {len(entries)} is cut off before its slot ends")
        slot = blob[at] * 256 + blob[at + 1]
        if slot >= SLOTS:
            raise refuse_bytes(f"record {len(entries)} names slot {slot}, and there are {SLOTS}")
        at += 2
        encoded_id = sized("id")
        if len(encoded_id) == 0 or len(encoded_id) > MAX_ID:
            raise refuse_bytes(
                f"record {len(entries)} has an id of {len(encoded_id)} bytes, want 1 to {MAX_ID}"
            )
        entries.append(RingListEntry(slot, encoded_id, sized("body")))
    return entries


def decode_ring_reply(payload: bytes) -> RingReply:
    """Reads a RING_REPLY payload. It refuses a document that is not the layout of the table
    (members in order, none duplicated, the stated types, absent rather than empty or false), one
    that is another kind of body (an admin reply, an error payload), and members that disagree
    with each other."""
    return _decode_ring_reply_at(payload, nested=False)


def _decode_ring_reply_at(payload: bytes, nested: bool) -> RingReply:
    """``nested`` is a reply that is an answer inside a batch: it may not be a batch, and is
    refused before its own answers are read."""
    problem = document_problem(payload, DEPTH)
    if problem is not None:
        raise refuse_bytes(f"a ring reply is not a valid BSON document: {problem}")
    members = elements_of(payload, "a ring reply")
    seen: set[str] = set()
    for member in members:
        if member.name in seen:
            raise refuse_bytes(
                f'a ring reply names "{member.name}" twice. Each member is written once'
            )
        seen.add(member.name)
    known = {member.name for member in DOCUMENTS["RingReplyDoc"].members}
    unknown = [member.name for member in members if member.name not in known]
    for group in FOREIGN_MEMBERS:
        if all(name in unknown for name in group):
            names = " and ".join(f'"{name}"' for name in group)
            raise refuse_bytes(
                f"a ring reply carries {names}, which belongs to another kind of body. "
                "It is not a RING_REPLY"
            )
    if nested and ("outcome" in seen or "answers" in seen):
        raise refuse_bytes("it is itself a batch reply; a batch does not nest")
    values = read_canonical("RingReplyDoc", payload, "reply")
    if isinstance(values.get("position"), str):
        values["position"] = _position_of(values["position"])
    reply = RingReply(**values)
    _check_reply(reply)
    return reply
