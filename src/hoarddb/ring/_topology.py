# SPDX-License-Identifier: Apache-2.0
"""RING_TOPOLOGY: the request (the epoch and state sequence the client holds) and the reply (the
members the table ranks, the witnesses that are never ranked, the table, and the databases the
session may see). The reply is read leniently for what a server one version ahead may send (a
member this reader does not know, an integer written wider or as a double that holds it) and
strictly for everything else: a bad number, an unchanged reply that carries more, a blob that
breaks its layout, a database row out of order, and a document that is not BSON or nests too deep.
Every size is checked before anything is made from it."""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from typing import Final, NamedTuple

from hoarddb.ring._canonical import RawElement, document_problem, elements_of
from hoarddb.ring._constants import LIMIT
from hoarddb.ring._members import RingMember, decode_ring_members
from hoarddb.ring._primitives import as_int
from hoarddb.ring._refusal import refuse_bytes, refuse_reply, refuse_request
from hoarddb.ring._slot_table import EMPTY_TABLE, RingSlotTable, decode_ring_slot_table

INT64_MAX: Final = 2**63 - 1
INT32_MAX: Final = 2**31 - 1
MAX_SAFE_INTEGER: Final = 2**53 - 1
# The levels a reply nests: the reply, the databases array, one database document.
DEPTH: Final = 4
DATABASE_MAX_NAME: Final = 1021
MAX_BODY: Final = LIMIT["MaxSubScanBody"]


class RingTopologyRequest(NamedTuple):
    """The epoch and state sequence the client holds; both 0 asks for the whole view."""

    epoch: int
    state_seq: int


def _counter(value: object, name: str, fix: str) -> int:
    whole = as_int(value)
    if whole is None:
        raise refuse_request(f"{name} is {value!r}, which is not a whole number. {fix}")
    if whole < 0 or whole > INT64_MAX:
        counts = "an epoch" if name == "epoch" else "a state sequence"
        raise refuse_request(f"{name} is {whole}, and {counts} counts from 0 to {INT64_MAX}. {fix}")
    return whole


def encode_ring_topology_request(epoch: int, state_seq: int) -> bytes:
    """The RING_TOPOLOGY payload: epoch then state_seq, both int64 and both written even at zero,
    because the node reads the two members and a zero pair asks for the whole view. The node
    answers unchanged only to a non-zero epoch that matches its own."""
    held_epoch = _counter(
        epoch, "epoch", "Send the epoch the last reply returned, or 0 for the whole view"
    )
    held_seq = _counter(
        state_seq,
        "state_seq",
        "Send the state_seq the last reply returned, or 0 for the whole view",
    )
    body = b"\x12epoch\x00" + struct.pack("<q", held_epoch)
    body += b"\x12state_seq\x00" + struct.pack("<q", held_seq) + b"\x00"
    return struct.pack("<i", len(body) + 4) + body


def decode_ring_topology_request(payload: bytes) -> RingTopologyRequest:
    """Reads a topology request: exactly epoch then state_seq, both int64, nothing else, nothing
    after."""
    members = elements_of(payload, "a topology request")
    if len(members) != 2 or members[0].name != "epoch" or members[1].name != "state_seq":
        listed = ", ".join(f'"{member.name}"' for member in members)
        raise refuse_bytes(
            "a topology request is the members epoch then state_seq and nothing else, and this "
            f"one has {listed}"
        )

    def read(member: RawElement) -> int:
        if member.type != 0x12:
            raise refuse_bytes(
                f"{member.name} of a topology request is an int64, and this is BSON type "
                f"0x{member.type:02x}. The wire does not widen it"
            )
        (value,) = struct.unpack_from("<q", payload, member.start)
        if value < 0:
            raise refuse_bytes(
                f"{member.name} of a topology request is {value}, and it counts from 0"
            )
        return int(value)

    return RingTopologyRequest(read(members[0]), read(members[1]))


@dataclass(frozen=True, slots=True)
class RingDatabase:
    """One database row of a topology reply: its name, its id, and the replication factor that
    sizes the copy set of each of its slots."""

    name: str
    id: int
    rf: int


@dataclass(frozen=True, slots=True)
class RingTopology:
    """A topology reply decoded. An unchanged reply holds only the epoch and state sequence, and
    the caller keeps the view it has; every other field of it is empty."""

    epoch: int
    state_seq: int
    unchanged: bool
    # The ranked data members, sorted by id bytes.
    members: list[RingMember]
    # The witnesses (voting or not), never ranked and never routed to.
    witnesses: list[RingMember]
    # How many members vote, from the committed voter list: a voter that is joining or dead is on
    # neither list.
    voters: int
    table: RingSlotTable
    databases: list[RingDatabase]


def ring_owner_of(topology: RingTopology, database: str, slot: int) -> RingMember | None:
    """The member that owns a slot of a database: the first live name of the first RF names of the
    slot's ranking, RF being the database's own factor. None when the database is not listed or no
    copy is live."""
    for row in topology.databases:
        if row.name == database:
            return topology.table.owner(slot, row.rf)
    return None


def _type_name(member: RawElement) -> str:
    return f"BSON type 0x{member.type:02x}"


def _integer_of(payload: bytes, member: RawElement, name: str) -> int:
    """An integer member of a reply: an int32, an int64, or a double that holds a whole number."""
    if member.type == 0x10:
        return int(struct.unpack_from("<i", payload, member.start)[0])
    if member.type == 0x12:
        return int(struct.unpack_from("<q", payload, member.start)[0])
    if member.type == 0x01:
        (real,) = struct.unpack_from("<d", payload, member.start)
        if real.is_integer() and abs(real) <= MAX_SAFE_INTEGER:
            return int(real)
        raise refuse_reply(name, f"{real} is not a whole number")
    raise refuse_reply(name, f"{_type_name(member)} is not an integer")


def _binary_of(payload: bytes, member: RawElement, name: str) -> bytes:
    if member.type != 0x05:
        raise refuse_reply(name, f"{_type_name(member)} is not binary")
    subtype = payload[member.start + 4]
    if subtype != 0:
        raise refuse_reply(name, f"binary of subtype {subtype}, and the wire writes subtype 0")
    return payload[member.start + 5 : member.start + member.width]


def _databases_of(payload: bytes, member: RawElement) -> list[RingDatabase]:
    if member.type != 0x04:
        raise refuse_reply("databases", f"{_type_name(member)} is not an array")
    array = payload[member.start : member.start + member.width]
    rows: list[RingDatabase] = []
    for row in elements_of(array, "databases"):
        if row.type != 0x03:
            raise refuse_reply("databases", "a row is not a document")
        document = array[row.start : row.start + row.width]
        fields = {field.name: field for field in elements_of(document, "a database row")}
        name = ""
        text = fields.get("name")
        if text is not None:
            if text.type != 0x02:
                raise refuse_reply("databases", "a database name is not a string")
            try:
                name = document[text.start + 4 : text.start + text.width - 1].decode("utf-8")
            except UnicodeDecodeError:
                raise refuse_reply("databases", "a database name is not UTF-8") from None
        database_id = fields.get("id")
        factor = fields.get("rf")
        rows.append(
            RingDatabase(
                name,
                0 if database_id is None else _integer_of(document, database_id, "databases"),
                0 if factor is None else _integer_of(document, factor, "databases"),
            )
        )
    return rows


def _check_databases(databases: list[RingDatabase]) -> None:
    """A name of 1 to 1021 bytes of UTF-8 listed once, ids ascending from 1, and a factor of 1 to
    2147483647."""
    seen: set[str] = set()
    previous = 0
    for database in databases:
        shown = json.dumps(database.name, ensure_ascii=False)
        size = len(database.name.encode("utf-8"))
        if size < 1 or size > DATABASE_MAX_NAME:
            raise refuse_reply(
                "databases",
                f"a database name is {size} bytes, and a name is 1 to {DATABASE_MAX_NAME} bytes "
                "of UTF-8",
            )
        if database.id <= previous:
            raise refuse_reply(
                "databases",
                f"database {shown} has id {database.id} after id {previous}: databases are listed "
                "by id ascending, from 1",
            )
        if database.rf < 1 or database.rf > INT32_MAX:
            raise refuse_reply(
                "databases",
                f"database {shown} has replication factor {database.rf}, and a factor is 1 to "
                f"{INT32_MAX}",
            )
        if database.name in seen:
            raise refuse_reply("databases", f"database {shown} is listed twice")
        seen.add(database.name)
        previous = database.id


def _decode_witnesses(blob: bytes | None, members: list[RingMember]) -> list[RingMember]:
    if blob is None:
        return []
    witnesses = decode_ring_members(blob, "witnesses")
    if not witnesses:
        raise refuse_reply(
            "witnesses", "the blob is present with no witness: it is left out when there is none"
        )
    ranked = {member.id for member in members}
    for witness in witnesses:
        if witness.id in ranked:
            raise refuse_reply(
                "witnesses",
                f"{json.dumps(witness.id, ensure_ascii=False)} is both a ranked member and a "
                "witness: a witness is never ranked",
            )
    return witnesses


def decode_ring_topology(payload: bytes) -> RingTopology:
    """Reads a RING_REPLY payload that answers a topology request."""
    if len(payload) == 0 or len(payload) > MAX_BODY:
        raise refuse_reply(
            "payload",
            f"the reply is {len(payload)} bytes, and a topology reply is one document of 1 to "
            f"{MAX_BODY} bytes",
        )
    problem = document_problem(payload, DEPTH)
    if problem is not None:
        raise refuse_reply("payload", problem)
    found: dict[str, RawElement] = {}
    for member in elements_of(payload, "a topology reply"):
        if member.name in found:
            raise refuse_reply(
                member.name, "the member is named twice. Each member is written once"
            )
        found[member.name] = member

    def number(name: str) -> int | None:
        member = found.get(name)
        return None if member is None else _integer_of(payload, member, name)

    epoch = number("epoch")
    state_seq = number("state_seq")
    voters = number("voters")
    if epoch is None or epoch < 0:
        raise refuse_reply(
            "epoch",
            "the reply has none" if epoch is None else f"{epoch}, and an epoch counts from 0",
        )
    if state_seq is None or state_seq < 0:
        raise refuse_reply(
            "state_seq",
            "the reply has none"
            if state_seq is None
            else f"{state_seq}, and a state sequence counts from 0",
        )
    if voters is not None and (voters < 0 or voters > INT32_MAX):
        raise refuse_reply("voters", f"{voters}, and a voter count is 0 to {INT32_MAX}")
    flag = found.get("unchanged")
    if flag is not None and flag.type != 0x08:
        raise refuse_reply("unchanged", f"{_type_name(flag)} is not a boolean")
    if flag is not None and payload[flag.start] == 1:
        if any(name in found for name in ("members", "witnesses", "table", "databases")) or (
            voters is not None and voters != 0
        ):
            raise refuse_reply(
                "unchanged",
                "an unchanged reply carries no members, witnesses, table, databases or voters: "
                "the view held stays as it is",
            )
        return RingTopology(epoch, state_seq, True, [], [], 0, EMPTY_TABLE, [])

    def blob(name: str) -> bytes | None:
        member = found.get(name)
        return None if member is None else _binary_of(payload, member, name)

    members_blob = blob("members")
    if members_blob is None:
        raise refuse_reply("members", "a reply that is not unchanged carries the members blob")
    table_blob = blob("table")
    if table_blob is None:
        raise refuse_reply("table", "a reply that is not unchanged carries the table")
    members = decode_ring_members(members_blob)
    witnesses = _decode_witnesses(blob("witnesses"), members)
    table = decode_ring_slot_table(table_blob, members)
    listed = found.get("databases")
    databases = [] if listed is None else _databases_of(payload, listed)
    _check_databases(databases)
    return RingTopology(epoch, state_seq, False, members, witnesses, voters or 0, table, databases)
