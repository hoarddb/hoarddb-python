# SPDX-License-Identifier: Apache-2.0
"""The lease verbs of a fifoStore or lifoStore field: the types a caller gets back from claim, ack,
release, extend and lease_get. A lease that is expired or unknown is an answer of the owner
(``live`` or ``found`` False), not an error; only the owner's refusals are errors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Final

from hoarddb.ring._constants import READ_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingWriteResult
from hoarddb.ring._document_requests import NO_PROLOGUE, write_result_of
from hoarddb.ring._fields import store_field
from hoarddb.ring._keyed import (
    ACK,
    CLAIM,
    EXTEND,
    LEASE_LEN,
    MAX_CLAIM,
    RELEASE,
    RingFieldEntry,
    RingKeyedRequest,
    RingRead,
    RingWrite,
)
from hoarddb.ring._primitives import as_bytes, as_int, encode_string_id
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._reply import RingReply

__all__ = [
    "ACK",
    "CLAIM",
    "EXTEND",
    "RELEASE",
    "RingLease",
    "RingLeaseChange",
    "RingLeaseRead",
    "check_claim_count",
    "check_extend_ms",
    "lease_change_of",
    "lease_copy",
    "lease_get_request",
    "lease_of",
    "lease_read_of",
    "lease_write_request",
]

# The bounds of an extend, in milliseconds.
MIN_EXTEND_MS: Final = 1000
MAX_EXTEND_MS: Final = 3_600_000
_QUEUES: Final = ("fifoStore", "lifoStore")


@dataclass(frozen=True, slots=True)
class RingLease:
    """What a claim returned: the lease id and the messages it holds."""

    # The 16-byte lease id; all zeros when the store had nothing to lease.
    id: bytes
    # The messages the lease holds, as BSON bytes, in the order a pop would have taken them.
    elements: list[bytes] = field(default_factory=list[bytes])
    result: RingWriteResult = field(default_factory=RingWriteResult)


@dataclass(frozen=True, slots=True)
class RingLeaseChange:
    """What an ack, a release or an extend answered."""

    # Whether the lease was still live. An ack's answer carries no such word, so it stays False.
    live: bool
    result: RingWriteResult = field(default_factory=RingWriteResult)


@dataclass(frozen=True, slots=True)
class RingLeaseRead:
    """What a lease_get answered."""

    # False when the lease is gone (expired, acked or never made): claim again.
    found: bool
    # The messages the live lease holds, as BSON bytes, in claim order.
    elements: list[bytes] = field(default_factory=list[bytes])


def lease_copy(lease: object) -> bytes:
    """A copy of ``lease``, which must be the 16 bytes a claim returned. The copy is what the
    request keeps, so the caller may reuse a bytearray it passed."""
    held = as_bytes(lease)
    if held is None or len(held) != LEASE_LEN:
        shown = "not bytes" if held is None else f"{len(held)} bytes"
        raise refuse_request(
            f"the lease id is {LEASE_LEN} bytes, the one a claim returns in its id, and this one "
            f"is {shown}"
        )
    return bytes(held)


def check_claim_count(count: object) -> int:
    """A claim's count: a whole number from 1 to 65535."""
    whole = as_int(count)
    if whole is None or whole < 1 or whole > MAX_CLAIM:
        raise refuse_request(
            f"claim asks for {count!r} messages; ask for 1 to {MAX_CLAIM} (the server's own "
            "ceiling applies)"
        )
    return whole


def check_extend_ms(lease_ms: object) -> int:
    """An extend's length of time: a whole number of milliseconds from 1000 to 3600000."""
    whole = as_int(lease_ms)
    if whole is None or whole < MIN_EXTEND_MS or whole > MAX_EXTEND_MS:
        raise refuse_request(
            f"extend asks for {lease_ms!r} ms; ask for {MIN_EXTEND_MS} to {MAX_EXTEND_MS}"
        )
    return whole


def _queue_field(info: RingBucketInfo, where: str, name: str) -> int:
    """The id of the declared field a lease verb works on: a fifoStore or lifoStore."""
    declared = store_field(info, where, name)
    if declared.type not in _QUEUES:
        raise refuse_request(
            f"{name} is a {declared.type}, not a fifoStore or lifoStore (bucket {where}). Leases "
            "belong to a queue: claim leases its messages, and ack, release, extend and lease_get "
            "answer a claim"
        )
    return declared.id


def lease_write_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    name: str,
    klass: int,
    *,
    count: int | None = None,
    lease: bytes | None = None,
    until: int | None = None,
) -> RingKeyedRequest:
    """A lease write (claim, ack, release or extend) on a queue field of document ``doc_id``."""
    field_id = _queue_field(info, where, name)
    write = RingWrite(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=klass,
        fields=[RingFieldEntry(field_id)],
        count=count,
        lease=lease,
        until=until,
    )
    return RingKeyedRequest(NO_PROLOGUE, write=write)


def lease_get_request(
    info: RingBucketInfo, where: str, doc_id: str, name: str, lease: bytes
) -> RingKeyedRequest:
    """A lease_get on a queue field of document ``doc_id``."""
    field_id = _queue_field(info, where, name)
    read = RingRead(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=READ_CLASS["RingClassLeaseGet"],
        field_id=field_id,
        lease=lease,
    )
    return RingKeyedRequest(NO_PROLOGUE, read=read)


def lease_of(reply: RingReply) -> RingLease:
    """The lease and messages of a claim's answer. A field with nothing to lease answers neither:
    the zero lease and no messages."""
    lease = reply.lease if reply.lease is not None and len(reply.lease) == LEASE_LEN else None
    return RingLease(
        lease if lease is not None else bytes(LEASE_LEN),
        list(reply.elements or []),
        write_result_of(reply),
    )


def lease_change_of(reply: RingReply) -> RingLeaseChange:
    """The answer of an ack, a release or an extend."""
    return RingLeaseChange(reply.found is True, write_result_of(reply))


def lease_read_of(reply: RingReply) -> RingLeaseRead:
    """The answer of a lease_get."""
    return RingLeaseRead(reply.found is True, list(reply.elements or []))
