# SPDX-License-Identifier: Apache-2.0
"""describe_bucket: the declaration in force of one bucket, which is also the header of every
keyed request to it (the bucket id, the declaration version and the schema version seen, and the
field table that turns a field name into the id the wire carries). A stored one is never changed,
only replaced. The Go driver's BucketInfo and bucketInfoOf are the reference."""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from typing import Any, Final

from hoarddb.ring._canonical import read_canonical, write_canonical
from hoarddb.ring._constants import WORDS
from hoarddb.ring._refusal import refuse_bytes


@dataclass(frozen=True, slots=True)
class RingFieldInfo:
    """One field of a bucket's field table."""

    id: int
    name: str
    type: str
    of: str | None = None


@dataclass(frozen=True, slots=True)
class RingAggregateInfo:
    """One maintained aggregate of a store field."""

    store: str
    kind: str
    id: int | None = None
    field: str | None = None
    by: str | None = None
    state: str | None = None


@dataclass(frozen=True, slots=True)
class RingExpireStore:
    """One expiring queue field: its name and the element path of its datetime."""

    field: str
    path: str


@dataclass(frozen=True, slots=True)
class RingBucketInfo:
    """The declaration in force of one bucket."""

    database: str
    name: str
    id: int
    state: str
    decl_version: int
    schema_version_seen: int
    fields: tuple[RingFieldInfo, ...]
    expire_field: str | None = None
    expire_stores: tuple[RingExpireStore, ...] = ()
    expire_pending: int | None = None
    expire_pending_more: bool | None = None
    aggregates: tuple[RingAggregateInfo, ...] = ()


_COMMAND: Final = WORDS["admin_command"]["AdminDescribeBucket"]
_STATES: Final = ("active", "dropping")
_BUCKET_ID: Final = re.compile(r"[0-9a-f]{16}")


def is_store_type(word: str) -> bool:
    """Whether a declared type word is one of the six store types."""
    return word.endswith("Store")


def encode_describe_bucket(database: str, bucket: str) -> bytes:
    """The RING_ADMIN body of a describe_bucket request."""
    return write_canonical(
        "adminDescribeDoc", {"cmd": _COMMAND, "database": database, "bucket": bucket}
    )


def _optional_text(member: dict[str, Any], name: str) -> str | None:
    value = member.get(name)
    return None if value is None else str(value)


def decode_describe_bucket(
    payload: bytes, database: str, name: str, command: str = _COMMAND
) -> RingBucketInfo:
    """Reads the reply to describe_bucket, or to the ``command`` that answers with the same
    document (create_bucket), for ``database.name``. A reply for another command, or one with an
    id or state the wire does not write, is refused."""
    read = read_canonical("adminBucketReplyDoc", payload, "reply")
    if read["cmd"] != command:
        raise refuse_bytes(
            f"asked {command} and the server answered {read['cmd']}. Check that the server is a "
            "hoarddb server of this version"
        )
    id_text: str = read["bucket_id"]
    if _BUCKET_ID.fullmatch(id_text) is None:
        raise refuse_bytes(
            f"bucket_id {id_text!r} is not 16 lowercase hex digits, for example 1f4a2c9b7de30015"
        )
    state: str = read["state"]
    if state not in _STATES:
        raise refuse_bytes(
            f"the state of a bucket is {' or '.join(_STATES)} and the server said {state!r}"
        )
    fields: list[dict[str, Any]] = read.get("fields") or []
    expire_stores: list[dict[str, Any]] = read.get("expire_stores") or []
    aggregates: list[dict[str, Any]] = read.get("aggregates") or []
    return RingBucketInfo(
        database=database,
        name=name,
        id=int(id_text, 16),
        state=sys.intern(state),
        decl_version=read["decl_version"],
        schema_version_seen=read["schema_version_seen"],
        fields=tuple(
            RingFieldInfo(
                id=field["id"],
                name=field["name"],
                # A handful of words repeat across every bucket: one object each, not one per field.
                type=sys.intern(field["type"]),
                of=_optional_text(field, "of"),
            )
            for field in fields
        ),
        expire_field=_optional_text(read, "expire_field"),
        expire_stores=tuple(
            RingExpireStore(field=store["field"], path=store["path"]) for store in expire_stores
        ),
        expire_pending=read.get("expire_pending"),
        expire_pending_more=read.get("expire_pending_more"),
        aggregates=tuple(
            RingAggregateInfo(
                store=aggregate["store"],
                kind=aggregate["kind"],
                id=aggregate.get("id"),
                field=_optional_text(aggregate, "field"),
                by=_optional_text(aggregate, "by"),
                state=_optional_text(aggregate, "state"),
            )
            for aggregate in aggregates
        ),
    )
