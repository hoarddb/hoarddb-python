# SPDX-License-Identifier: Apache-2.0
"""The structured forms of ring-inputs.json for RING_KEYED, turned into the requests the keyed
codec takes. The file's forms are written the way the wire module writes them (hex for bytes, an
empty string for an absent name), so this is the one place that reads them."""

from __future__ import annotations

from typing import Any

import ejson
from hoarddb._bson import serialize
from hoarddb.ring._keyed import (
    RingAggregateRead,
    RingFieldEntry,
    RingGuardTerm,
    RingKeyedRequest,
    RingRead,
    RingWrite,
)
from hoarddb.ring._options import RingExpandSpec, RingReadOptions
from hoarddb.ring._primitives import Prologue

Form = dict[str, Any]

# The classes this driver writes: the four document writes, the store verb, the four lease writes,
# and the reads of one document, one page, one count, one lease, one key, named fields and an
# aggregate.
KEYED_CLASSES_OF_UNIT_3: tuple[int, ...] = (
    0x01,
    0x02,
    0x03,
    0x04,
    0x05,
    0x06,
    0x07,
    0x08,
    0x09,
    0x81,
    0x82,
    0x83,
    0x84,
    0x87,
    0x88,
    0x89,
    0x8B,
)


def options_of(form: Form | None) -> RingReadOptions | None:
    if form is None:
        return None
    expand: list[RingExpandSpec] | None = None
    if "expand" in form:
        expand = []
        for entry in form["expand"]:
            spec = RingExpandSpec()
            for name in ("field", "database", "bucket"):
                if entry.get(name) not in (None, ""):
                    setattr(spec, name, entry[name])
            if "fields" in entry:
                spec.fields = entry["fields"]
            if "where" in entry:
                spec.where = serialize(ejson.to_python(entry["where"]))
            expand.append(spec)
    return RingReadOptions(local=True if form.get("local") is True else None, expand=expand)


def write_of(form: Form) -> RingWrite:
    write = RingWrite(
        klass=form["class"],
        bucket_id=form["bucket_id"],
        decl_version=form["decl_version"],
        schema_seen=form["schema_seen"],
        encoded_id=bytes.fromhex(form["id_hex"]),
    )
    if "id_value_hex" in form:
        write.id_value = bytes.fromhex(form["id_value_hex"])
    if "fields" in form:
        write.fields = [
            RingFieldEntry(
                field_id=entry["id"],
                update_op=entry.get("op"),
                verb=entry.get("verb"),
                value=bytes.fromhex(entry["value_hex"]) if "value_hex" in entry else None,
            )
            for entry in form["fields"]
        ]
    if "guard" in form:
        write.guard = [
            RingGuardTerm(field_id=term["id"], value=bytes.fromhex(term["value_hex"]))
            for term in form["guard"]
        ]
    if "return" in form:
        write.return_mode = form["return"]
    if "count" in form:
        write.count = form["count"]
    if "lease_hex" in form:
        write.lease = bytes.fromhex(form["lease_hex"])
    if "until" in form:
        write.until = form["until"]
    return write


def read_of(form: Form) -> RingRead:
    read = RingRead(
        klass=form["class"],
        bucket_id=form["bucket_id"],
        decl_version=form["decl_version"],
        schema_seen=form["schema_seen"],
        encoded_id=bytes.fromhex(form["id_hex"]),
    )
    if "field_id" in form:
        read.field_id = form["field_id"]
    if "limit" in form:
        read.limit = form["limit"]
    if "after_hex" in form:
        read.after = bytes.fromhex(form["after_hex"])
    if "key" in form:
        read.key = form["key"]
    if "fields" in form:
        read.field_names = form["fields"]
    if "lease_hex" in form:
        read.lease = bytes.fromhex(form["lease_hex"])
    if "aggregate" in form:
        aggregate = form["aggregate"]
        read.aggregate = RingAggregateRead(
            kind=aggregate["kind"], field=aggregate.get("field", ""), by=aggregate.get("by", "")
        )
    options = options_of(form.get("options"))
    if options is not None:
        read.options = options
    return read


def keyed_request_of(form: Form) -> RingKeyedRequest:
    """The keyed request of a ring-inputs row whose opcode is RING_KEYED."""
    prologue = Prologue(
        epoch=form["prologue"]["epoch"],
        state_seq=form["prologue"]["state_seq"],
        deadline_ms=form["prologue"]["deadline_ms"],
    )
    if "write" in form:
        return RingKeyedRequest(prologue=prologue, write=write_of(form["write"]))
    return RingKeyedRequest(prologue=prologue, read=read_of(form["read"]))
