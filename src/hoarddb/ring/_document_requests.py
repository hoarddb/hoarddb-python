# SPDX-License-Identifier: Apache-2.0
"""The keyed requests of the document methods (insert, upsert, delete, update, get) and the answer
of a write. Each builder takes the bucket's header, so a header refresh builds the request again
from the fresh declaration. Nothing here sends: a request the wire refuses is refused before a
byte goes out."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final, cast

from hoarddb.ring._constants import READ_CLASS, UPDATE_OPERATOR, WRITE_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingDoc, RingUpdate, RingWriteResult
from hoarddb.ring._fields import field_named, scalar_field
from hoarddb.ring._keyed import (
    RingFieldEntry,
    RingGuardTerm,
    RingKeyedRequest,
    RingRead,
    RingWrite,
)
from hoarddb.ring._primitives import Prologue, encode_string_id
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._reply import RingReply
from hoarddb.ring._values import typed_value

NO_PROLOGUE: Final = Prologue(epoch=0, state_seq=0, deadline_ms=0)
_RETURN_MODE: Final = {"after": 1, "before": 2}

_STORE_ADVICE: Final = "An update changes scalar fields. Change a store with push, put, pop or take"


def _by_field_id(entry: RingFieldEntry | RingGuardTerm) -> int:
    return entry.field_id


def whole_write_request(
    info: RingBucketInfo, where: str, klass: int, doc_id: str, doc: RingDoc
) -> RingKeyedRequest:
    """An insert or an upsert of a whole document: its scalar fields in field-id order."""
    fields = [
        RingFieldEntry(
            field_id=field.id,
            value=typed_value(field.type, value, name),
        )
        for name, value in doc.items()
        for field in [
            scalar_field(
                info,
                where,
                name,
                "a document",
                "A document holds scalars: write to a store with push or put after the "
                "document exists",
            )
        ]
    ]
    fields.sort(key=_by_field_id)
    write = RingWrite(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=klass,
        id_value=typed_value("string", doc_id, "_id_"),
        fields=fields,
    )
    return RingKeyedRequest(NO_PROLOGUE, write=write)


def _guard_of(
    info: RingBucketInfo,
    where: str,
    write: RingWrite,
    guard: Mapping[str, Any] | None,
    return_mode: str | None,
) -> None:
    """The guard and the return mode of an update or a delete, set on ``write``."""
    if return_mode is not None:
        if return_mode not in _RETURN_MODE:
            raise refuse_request(f'return_ is "after" or "before", not {return_mode!r}')
        if return_mode == "after" and write.klass == WRITE_CLASS["OpDelete"]:
            raise refuse_request(
                f"a delete of {where} has no after; use return_='before' to get the document back"
            )
        write.return_mode = _RETURN_MODE[return_mode]
    if guard is None:
        return
    terms = [
        RingGuardTerm(
            field.id,
            typed_value(field.type, value, name),
        )
        for name, value in guard.items()
        for field in [
            scalar_field(
                info,
                where,
                name,
                "a guard",
                "A guard compares scalar fields; to act on a store, claim or ack its elements",
            )
        ]
    ]
    terms.sort(key=_by_field_id)
    write.guard = terms


def _target(info: RingBucketInfo, klass: int, doc_id: str) -> RingWrite:
    return RingWrite(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=klass,
    )


def delete_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    guard: Mapping[str, Any] | None,
    return_mode: str | None,
) -> RingKeyedRequest:
    """A delete of document ``doc_id``; with a guard only while it holds, with ``before`` it sends
    the document back."""
    write = _target(info, WRITE_CLASS["OpDelete"], doc_id)
    _guard_of(info, where, write, guard, return_mode)
    return RingKeyedRequest(NO_PROLOGUE, write=write)


def _refuse_modifier(operator: str, name: str, where: str, operand: object) -> None:
    """A push or addToSet operand that is a mapping with a member named with a leading $ carries a
    modifier, which is not built."""
    if not isinstance(operand, Mapping):
        return
    members = cast("Mapping[object, object]", operand)
    modifier = next((key for key in members if isinstance(key, str) and key.startswith("$")), None)
    if modifier is not None:
        raise refuse_request(
            f'{operator} of "{name}" in {where} does not take {modifier}: only one plain value is '
            "appended. Send the value itself, or one update for each value"
        )


def _update_fields(info: RingBucketInfo, where: str, change: RingUpdate) -> list[RingFieldEntry]:
    """The field entries of an update in field-id order, each field named by one operation."""
    fields: list[RingFieldEntry] = []

    def add(name: str, update_op: int, value: bytes | None = None) -> None:
        field = scalar_field(info, where, name, "an update", _STORE_ADVICE)
        if any(existing.field_id == field.id for existing in fields):
            raise refuse_request(
                f'field "{name}" of bucket {where} is named by two operations. Send one '
                "operation for each field"
            )
        fields.append(RingFieldEntry(field.id, update_op=update_op, value=value))

    typed: tuple[tuple[str, int, Mapping[str, Any] | None], ...] = (
        ("set", UPDATE_OPERATOR["UpdateSet"], change.set),
        ("inc", UPDATE_OPERATOR["UpdateInc"], change.inc),
        ("mul", UPDATE_OPERATOR["UpdateMul"], change.mul),
        ("min", UPDATE_OPERATOR["UpdateMin"], change.min),
        ("max", UPDATE_OPERATOR["UpdateMax"], change.max),
    )
    elements: tuple[tuple[str, int, Mapping[str, Any] | None], ...] = (
        ("push", UPDATE_OPERATOR["UpdatePush"], change.push),
        ("add_to_set", UPDATE_OPERATOR["UpdateAddToSet"], change.add_to_set),
    )
    for _, update_op, operands in typed:
        for name, operand in (operands or {}).items():
            field = scalar_field(info, where, name, "an update", _STORE_ADVICE)
            add(name, update_op, typed_value(field.type, operand, name))
    for member, update_op, operands in elements:
        for name, operand in (operands or {}).items():
            _refuse_modifier(member, name, where, operand)
            add(name, update_op, typed_value("any", operand, name))
    for name in change.unset or []:
        add(name, UPDATE_OPERATOR["UpdateUnset"])
    for name, target in (change.rename or {}).items():
        if not isinstance(cast("object", target), str):
            raise refuse_request(
                f'rename of "{name}" in {where} needs the target field\'s name as a string, got '
                f'{type(target).__name__}. Send {{"{name}": "<declared field>"}}'
            )
        destination = field_named(info, target)
        if destination is None:
            raise refuse_request(
                f'rename of "{name}" in {where}: "{target}" is not a declared field, and a field '
                "cannot get a name the bucket does not declare. Declare it first with alter bucket"
            )
        add(name, UPDATE_OPERATOR["UpdateRenameTo"], destination.id.to_bytes(2, "big"))
    fields.sort(key=_by_field_id)
    return fields


def update_request(
    info: RingBucketInfo,
    where: str,
    doc_id: str,
    change: RingUpdate,
    guard: Mapping[str, Any] | None,
    return_mode: str | None,
) -> RingKeyedRequest:
    """An update of document ``doc_id``: the operators of ``change``, in one write."""
    write = _target(info, WRITE_CLASS["OpUpdate"], doc_id)
    write.fields = _update_fields(info, where, change)
    _guard_of(info, where, write, guard, return_mode)
    return RingKeyedRequest(NO_PROLOGUE, write=write)


def get_request(info: RingBucketInfo, doc_id: str) -> RingKeyedRequest:
    """A get of document ``doc_id``."""
    read = RingRead(
        info.id,
        info.decl_version,
        info.schema_version_seen,
        encode_string_id(doc_id),
        klass=READ_CLASS["RingClassGet"],
    )
    return RingKeyedRequest(NO_PROLOGUE, read=read)


def write_result_of(reply: RingReply) -> RingWriteResult:
    """What a write answered, as the caller reads it. A member the reply did not carry is None."""
    position = reply.position
    return RingWriteResult(
        outcome=reply.write_outcome,
        copies=reply.copies_confirmed,
        position=None if position is None else f"{position.epoch}:{position.seq}",
        deduped=bool(reply.deduped),
        not_applied=reply.write_outcome == "not_applied",
        reason=reply.reason,
        guard_field=reply.guard_field,
        document=reply.document if reply.document else None,
        document_truncated=bool(reply.document_truncated),
    )
