# SPDX-License-Identifier: Apache-2.0
"""The bytes of a topology reply, written by hand from the layout in the wire note, so a test never
takes an expected byte from the decoder under test: a members blob, a table of ranks, and the reply
document."""

from __future__ import annotations

import struct
from collections.abc import Callable
from dataclasses import dataclass, field

import rawbson


def uvarint(value: int) -> bytes:
    out = bytearray()
    rest = value
    while rest >= 0x80:
        out.append((rest & 0x7F) | 0x80)
        rest >>= 7
    out.append(rest)
    return bytes(out)


def text(value: str | bytes) -> bytes:
    raw = value.encode("utf-8") if isinstance(value, str) else value
    return uvarint(len(raw)) + raw


def member_row(
    state: int,
    flags: int,
    member_id: str | bytes,
    data_addr: str | bytes,
    client_addr: str | bytes,
) -> bytes:
    """One member row: the state byte, the flags byte, then the id, the data address and the
    client address."""
    return bytes([state, flags]) + text(member_id) + text(data_addr) + text(client_addr)


def blob_of(*rows: bytes) -> bytes:
    """A members blob: the count, then the rows."""
    return uvarint(len(rows)) + b"".join(rows)


def table_of(row_of: Callable[[int], list[int]]) -> bytes:
    """A table: for each of the 8192 slots a count, then that many rank indices."""
    out = bytearray()
    for slot in range(8192):
        row = row_of(slot)
        out += uvarint(len(row))
        for index in row:
            out += uvarint(index)
    return bytes(out)


def rotation(count: int) -> Callable[[int], list[int]]:
    """The members of a cluster of ``count`` ranked from slot modulo count."""

    def row_of(slot: int) -> list[int]:
        return [(slot + place) % count for place in range(count)]

    return row_of


@dataclass(frozen=True)
class Wide:
    """A number of a given BSON width, so a test can write it as the wrong one."""

    kind: str
    value: int | float


def int32_of(value: int) -> Wide:
    return Wide("int32", value)


def int64_of(value: int) -> Wide:
    return Wide("int64", value)


def double_of(value: float) -> Wide:
    return Wide("double", value)


@dataclass(frozen=True)
class DatabaseRow:
    """A database row of a reply, written the way the node writes it unless a width is given."""

    name: str
    id: Wide
    rf: Wide


def database_row(name: str, database_id: int, rf: int | Wide) -> DatabaseRow:
    return DatabaseRow(name, int64_of(database_id), int32_of(rf) if isinstance(rf, int) else rf)


def number(name: str, wide: Wide) -> bytes:
    if wide.kind == "int32":
        return rawbson.element(0x10, name, rawbson.int32(int(wide.value)))
    if wide.kind == "int64":
        return rawbson.element(0x12, name, struct.pack("<q", int(wide.value)))
    return rawbson.element(0x01, name, struct.pack("<d", float(wide.value)))


def binary(name: str, data: bytes) -> bytes:
    return rawbson.element(0x05, name, rawbson.int32(len(data)) + b"\x00" + data)


@dataclass
class ReplyParts:
    """The members of a topology reply, by name; a member left None is absent."""

    epoch: Wide | None = None
    state_seq: Wide | None = None
    unchanged: bool | None = None
    members: bytes | None = None
    witnesses: bytes | None = None
    voters: Wide | None = None
    table: bytes | None = None
    databases: list[DatabaseRow] | None = None
    # Elements added after the rest, written by the test.
    extra: list[bytes] = field(default_factory=lambda: [])


def reply_document(parts: ReplyParts) -> bytes:
    elements: list[bytes] = []
    if parts.epoch is not None:
        elements.append(number("epoch", parts.epoch))
    if parts.state_seq is not None:
        elements.append(number("state_seq", parts.state_seq))
    if parts.unchanged is not None:
        elements.append(rawbson.element(0x08, "unchanged", b"\x01" if parts.unchanged else b"\x00"))
    if parts.members is not None:
        elements.append(binary("members", parts.members))
    if parts.witnesses is not None:
        elements.append(binary("witnesses", parts.witnesses))
    if parts.voters is not None:
        elements.append(number("voters", parts.voters))
    if parts.table is not None:
        elements.append(binary("table", parts.table))
    if parts.databases is not None:
        rows = [
            rawbson.element(
                0x03,
                str(index),
                rawbson.document(
                    rawbson.string_element("name", row.name),
                    number("id", row.id),
                    number("rf", row.rf),
                ),
            )
            for index, row in enumerate(parts.databases)
        ]
        elements.append(rawbson.element(0x04, "databases", rawbson.document(*rows)))
    elements.extend(parts.extra)
    return rawbson.document(*elements)


def first_call_parts() -> ReplyParts:
    """The reply the "first call" row of the corpus carries, rebuilt from its facts so a test can
    break one member."""
    return ReplyParts(
        epoch=int64_of(4),
        state_seq=int64_of(9),
        voters=int32_of(3),
        members=blob_of(
            member_row(2, 1, "node-a", "192.0.2.1:4433", "a.example:7434"),
            member_row(3, 1, "node-b", "192.0.2.2:4433", ""),
            member_row(2, 0, "node-c", "192.0.2.3:4433", ""),
        ),
        witnesses=blob_of(member_row(2, 1, "node-w", "192.0.2.4:4433", "")),
        table=table_of(rotation(3)),
        databases=[database_row("app", 1, 2), database_row("logs", 2, 1)],
    )
