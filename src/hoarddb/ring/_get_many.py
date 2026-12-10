# SPDX-License-Identifier: Apache-2.0
"""RING_GET_MANY: reads of whole documents, many keys in one frame. The request is the 20-byte
client prologue once, a count byte (1 to 255), then each key as a 2-byte big-endian length and the
body of a RING_KEYED get (0x81) or get_fields (0x89) read, so the keys may name different buckets
and databases. The reply is a RING_REPLY with an outcome and one answer per key, in request order.
Reads only, no atomicity and no snapshot. What the decoder accepts the encoder writes back to the
same bytes."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Final

from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._constants import LIMIT, READ_CLASS, WRITE_CLASS
from hoarddb.ring._error_frame import RingErrorFrame
from hoarddb.ring._keyed import RingRead, decode_ring_read, encode_ring_read
from hoarddb.ring._primitives import Prologue, decode_prologue, encode_prologue
from hoarddb.ring._refusal import refuse_bytes, refuse_request
from hoarddb.ring._reply import RingAnswerError, decode_ring_answers, decode_ring_reply

MAX_KEYS: Final = LIMIT["MaxGetManyKeys"]
PROLOGUE_LEN: Final = LIMIT["RingPrologueLen"]
REQUEST_ID_LEN: Final = LIMIT["RequestIDLen"]
# A frame's length counts its opcode and request id as well as the payload.
MAX_PAYLOAD: Final = LIMIT["MaxSubScanBody"] - 1 - REQUEST_ID_LEN
GET: Final = READ_CLASS["RingClassGet"]
GET_FIELDS: Final = READ_CLASS["RingClassGetFields"]
_NOTHING_SENT: Final = ". Nothing was sent"


@dataclass(slots=True)
class RingGetManyRequest:
    """One RING_GET_MANY: the client prologue of the whole frame and the reads in request order;
    answer i belongs to reads[i]."""

    prologue: Prologue
    reads: list[RingRead]


def _size_message(count: int) -> str | None:
    if count == 0:
        return f"RING_GET_MANY carries 0 keys. Send 1 to {MAX_KEYS} keys, or use Get for one"
    if count > MAX_KEYS:
        return (
            f"at most {MAX_KEYS} keys go in one get-many frame and this has {count}. Split it "
            f"into frames of {MAX_KEYS} or fewer"
        )
    return None


def check_ring_get_many_size(count: int) -> None:
    """Refuses a frame of ``count`` keys that cannot be sent: none, or more than 255."""
    message = _size_message(count)
    if message is not None:
        raise refuse_request(message)


_CLASS_NAMES: Final = {
    WRITE_CLASS["OpInsert"]: "an insert",
    WRITE_CLASS["OpUpdate"]: "an update",
    WRITE_CLASS["OpUpsert"]: "an upsert",
    WRITE_CLASS["OpDelete"]: "a delete",
    WRITE_CLASS["OpStoreVerb"]: "a store verb",
    WRITE_CLASS["OpClaim"]: "a claim",
    WRITE_CLASS["OpAck"]: "an ack",
    WRITE_CLASS["OpRelease"]: "a release",
    WRITE_CLASS["OpExtend"]: "an extend",
    READ_CLASS["RingClassPeek"]: "a peek",
    READ_CLASS["RingClassStoreList"]: "a store list",
    READ_CLASS["RingClassStoreCount"]: "a store count",
    READ_CLASS["RingClassLeaseGet"]: "a lease_get",
    READ_CLASS["RingClassStoreGet"]: "a store_get",
    READ_CLASS["RingClassNearest"]: "a nearest",
    READ_CLASS["RingClassAggregate"]: "an aggregate read",
}


def _class_phrase(klass: int) -> str:
    """The phrase a refusal names a class byte by: "an update (class 0x02)"."""
    hexed = f"0x{klass:02x}"
    name = _CLASS_NAMES.get(klass)
    return f"class {hexed}" if name is None else f"{name} (class {hexed})"


def _is_read(klass: int) -> bool:
    return (
        GET <= klass <= READ_CLASS["RingClassStoreCount"]
        or READ_CLASS["RingClassLeaseGet"] <= klass <= READ_CLASS["RingClassAggregate"]
    )


def _class_message(index: int, count: int, klass: int) -> str:
    key = f"key {index} of {count} is {_class_phrase(klass)}"
    if WRITE_CLASS["OpInsert"] <= klass <= WRITE_CLASS["OpExtend"]:
        return f"{key}. A get-many reads documents only; send writes in a RING_BATCH"
    if _is_read(klass):
        return (
            f"{key}. A get-many reads whole documents (get 0x{GET:x}, get_fields "
            f"0x{GET_FIELDS:x}); read a store with a store list"
        )
    return (
        f"{key}, which is neither a write (0x01 to 0x09) nor a read (0x81 to 0x84, 0x87 to "
        f"0x8B). A get-many reads documents only: send get (0x{GET:x}) or get_fields "
        f"(0x{GET_FIELDS:x})"
    )


def _expand_message(index: int, count: int) -> str:
    return (
        f"key {index} of {count} asks for expand. A get-many does not expand; read one document "
        "with its expansion, or a store page with the documents its keys name"
    )


def _asks_for_expand(read: RingRead) -> bool:
    return read.options is not None and bool(read.options.expand)


def encode_ring_get_many(request: RingGetManyRequest) -> bytes:
    """The RING_GET_MANY payload of a request. It refuses what decode_ring_get_many would not
    accept, with the key named, before any byte is sent."""
    count = len(request.reads)
    check_ring_get_many_size(count)
    parts = [encode_prologue(request.prologue), bytes([count])]
    size = PROLOGUE_LEN + 1
    for index, read in enumerate(request.reads):
        if read.klass not in (GET, GET_FIELDS):
            raise refuse_request(_class_message(index, count, read.klass))
        if _asks_for_expand(read):
            raise refuse_request(_expand_message(index, count))
        try:
            body = encode_ring_read(read)
        except InvalidArgumentError as refusal:
            raise refuse_request(
                f"key {index} of {count}: {refusal.message.removesuffix(_NOTHING_SENT)}"
            ) from None
        # A get body is far under 65535 bytes: its names, trailer and id are all bounded.
        parts += [struct.pack(">H", len(body)), body]
        size += 2 + len(body)
        if size > MAX_PAYLOAD:
            raise refuse_request(
                f"the get-many frame is over {MAX_PAYLOAD} bytes at key {index} of {count} and a "
                f"frame holds at most {MAX_PAYLOAD}. Split it into smaller frames"
            )
    return b"".join(parts)


def decode_ring_get_many(payload: bytes) -> RingGetManyRequest:
    """Reads a RING_GET_MANY payload. It never trusts a length: each key is read by the decoder of
    a read body on exactly the bytes its 2-byte length delimits. A count of zero, a length of zero
    or past the bytes left, a class other than get and get_fields, expand and bytes after the last
    key are refused, naming the key where decoding stopped."""
    if len(payload) > MAX_PAYLOAD:
        raise refuse_bytes(
            f"a get-many request is {len(payload)} bytes and a frame holds at most {MAX_PAYLOAD}"
        )
    if len(payload) < PROLOGUE_LEN + 1:
        raise refuse_bytes(
            f"a get-many request starts with a {PROLOGUE_LEN}-byte client prologue and a 1-byte "
            f"count of keys, and this one is {len(payload)} bytes"
        )
    prologue = decode_prologue(payload)
    count = payload[PROLOGUE_LEN]
    problem = _size_message(count)
    if problem is not None:
        raise refuse_bytes(problem)
    reads: list[RingRead] = []
    at = PROLOGUE_LEN + 1
    for index in range(count):
        if len(payload) - at < 2:
            raise refuse_bytes(
                f"key {index} of {count} is missing: the count says {count} keys and the bytes "
                f"end after {index}. Nothing was read; send the count of keys you include, each "
                "as a 2-byte length and its body"
            )
        (size,) = struct.unpack_from(">H", payload, at)
        at += 2
        if size == 0:
            raise refuse_bytes(
                f"key {index} of {count} has a length of 0. Nothing was read; send each key as "
                "the 2-byte byte length of its read body and then the body"
            )
        if size > len(payload) - at:
            raise refuse_bytes(
                f"key {index} of {count} claims {size} bytes and {len(payload) - at} remain. "
                "Nothing was read; send each key as the 2-byte byte length of its read body and "
                "then exactly that many bytes"
            )
        body = payload[at : at + size]
        at += size
        klass = body[0]
        if klass not in (GET, GET_FIELDS):
            raise refuse_bytes(_class_message(index, count, klass))
        try:
            read = decode_ring_read(body)
        except ProtocolError as refusal:
            raise refuse_bytes(
                f"key {index} of {count}: {refusal.message}. Nothing was read"
            ) from None
        if _asks_for_expand(read):
            raise refuse_bytes(_expand_message(index, count))
        reads.append(read)
    if at != len(payload):
        raise refuse_bytes(
            f"key {count - 1} of {count}: {len(payload) - at} bytes follow the last key. Nothing "
            "was read; send exactly the keys you counted"
        )
    return RingGetManyRequest(prologue, reads)


@dataclass(frozen=True, slots=True)
class GetManyNotFound:
    """A key whose document is gone: an answer, not an error."""


@dataclass(frozen=True, slots=True)
class GetManyFound:
    """A key answered with its document."""

    document: bytes
    # "local" when a ready copy on the receiving node answered, "owner" when the owner did.
    served_from: str | None = None


@dataclass(frozen=True, slots=True)
class GetManyError:
    """The refusal of one key alone; the others are still answered."""

    error: RingErrorFrame


# What one key of a get-many came to.
GetManyAnswer = GetManyNotFound | GetManyFound | GetManyError


def decode_ring_get_many_reply(payload: bytes, keys: int) -> list[GetManyAnswer]:
    """Reads the RING_REPLY of a get-many of ``keys`` keys: an outcome and exactly one answer per
    key, in request order. A key whose document is gone is GetManyNotFound; a refused key is an
    error of that key alone and the others are still answered. An answer that cannot be read
    refuses the whole reply."""
    reply = decode_ring_reply(payload)
    if reply.outcome is None or reply.answers is None:
        raise refuse_bytes(
            "the reply of a get-many carries no answers: it is a RING_REPLY with an outcome and "
            "one answer per key"
        )
    answers = decode_ring_answers(reply)
    if len(answers) != keys:
        raise refuse_bytes(
            f"the server answered a get-many of {keys} keys with {len(answers)} answers"
        )
    decoded: list[GetManyAnswer] = []
    for index, answer in enumerate(answers):
        if isinstance(answer, RingAnswerError):
            decoded.append(GetManyError(answer.error))
            continue
        lone = answer.reply
        if lone.found is not True:
            decoded.append(GetManyNotFound())
            continue
        documents = lone.elements or []
        if len(documents) != 1:
            raise refuse_bytes(
                f"the server answered key {index} as found with {len(documents)} documents, want 1"
            )
        decoded.append(GetManyFound(documents[0], lone.served_from))
    return decoded
