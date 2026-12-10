# SPDX-License-Identifier: Apache-2.0
"""RING_TOPOLOGY: the request (the epoch and state sequence the client holds, both written even at
zero) and the reply (the members, the witnesses, the slot table and the databases a session may
see). The reply is read leniently for what a server one version ahead may send (a member this reader
does not know, an integer of another width) and strictly for everything else: every bound the node
holds is held here, and a refusal names the member of the reply that is wrong."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from typing import Any

import pytest

import rawbson
import vectors
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._error_frame import decode_ring_error_frame
from hoarddb.ring._members import RingMember
from hoarddb.ring._topology import (
    RingDatabase,
    RingTopology,
    decode_ring_topology,
    decode_ring_topology_request,
    encode_ring_topology_request,
    ring_owner_of,
)
from ringtopology import (
    ReplyParts,
    blob_of,
    database_row,
    double_of,
    first_call_parts,
    int32_of,
    int64_of,
    member_row,
    reply_document,
    rotation,
    table_of,
)

ROWS = [
    row for row in vectors.driver_vectors(group="ring") if row["name"].startswith("ring topology")
]
EXCHANGES = [row for row in ROWS if row["kind"] == "exchange"]
REFUSED_REQUESTS = [
    row for row in ROWS if row["kind"] == "refuse" and row["refuse"]["direction"] == "request"
]
REFUSED_REPLIES = [
    row for row in ROWS if row["kind"] == "refuse" and row["refuse"]["direction"] == "reply"
]

FIRST_CALL = "ring topology: the first call after AUTH"
SINGLE_NODE = "ring topology: a single node"
CURRENT = "ring topology: the view held is current"
WITNESS = "ring topology: a witness is listed apart from the members"
REFUSED_SESSION = "ring topology: a session the server refuses"
WIDENED = "ring topology reply refused: a widened integer"


def named(name: str) -> dict[str, Any]:
    return next(row for row in ROWS if row["name"] == name)


def reply_of(name: str) -> bytes:
    return bytes.fromhex(named(name)["response"]["payload_hex"])


def request_hex(name: str) -> str:
    return str(named(name)["request"]["payload_hex"])


def test_the_topology_rows_of_the_corpus_are_there_to_be_replayed() -> None:
    assert len(EXCHANGES) == 5, "four replies and one refusal"
    assert len(REFUSED_REQUESTS) == 4
    assert len(REFUSED_REPLIES) == 11, "ten the driver refuses and one it reads on purpose"


# ---- the request -------------------------------------------------------------------------------


def test_a_request_is_two_int64_members_both_written_at_zero_as_the_servers_rows_do() -> None:
    assert encode_ring_topology_request(0, 0).hex() == request_hex(FIRST_CALL)
    assert encode_ring_topology_request(4, 9).hex() == request_hex(CURRENT)


def test_a_negative_epoch_or_state_sequence_is_refused_at_the_call_and_named() -> None:
    with pytest.raises(InvalidArgumentError, match=r"epoch is -1.*Nothing was sent"):
        encode_ring_topology_request(-1, 0)
    with pytest.raises(InvalidArgumentError, match="state_seq is -1"):
        encode_ring_topology_request(0, -1)
    with pytest.raises(InvalidArgumentError):
        encode_ring_topology_request(1.5, 0)  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError):
        encode_ring_topology_request(True, 0)
    with pytest.raises(InvalidArgumentError):
        encode_ring_topology_request(0, 2**63)


def test_every_topology_request_of_the_corpus_reads_back_and_writes_the_same_bytes() -> None:
    for row in EXCHANGES:
        payload = str(row["request"]["payload_hex"])
        epoch, state_seq = decode_ring_topology_request(bytes.fromhex(payload))
        assert encode_ring_topology_request(epoch, state_seq).hex() == payload, row["name"]


def test_the_four_refused_request_rows_are_refused_from_their_bytes() -> None:
    assert len(REFUSED_REQUESTS) == 4
    for row in REFUSED_REQUESTS:
        with pytest.raises(ProtocolError):
            decode_ring_topology_request(bytes.fromhex(row["request"]["payload_hex"]))


# ---- the reply rows ----------------------------------------------------------------------------


def names(members: list[RingMember]) -> list[str]:
    return [member.id for member in members]


def test_the_first_call_decodes_to_its_view_of_the_cluster() -> None:
    view = decode_ring_topology(reply_of(FIRST_CALL))
    assert (view.epoch, view.state_seq, view.unchanged, view.voters) == (4, 9, False, 3)
    assert view.members == [
        RingMember("node-a", "active", True, "192.0.2.1:4433", "a.example:7434"),
        RingMember("node-b", "down", True, "192.0.2.2:4433", ""),
        RingMember("node-c", "active", False, "192.0.2.3:4433", ""),
    ]
    assert view.witnesses == [RingMember("node-w", "active", True, "192.0.2.4:4433", "")]
    assert view.databases == [RingDatabase("app", 1, 2), RingDatabase("logs", 2, 1)]


def test_the_first_calls_table_ranks_as_the_row_does_and_the_owner_is_the_first_live_copy() -> None:
    view = decode_ring_topology(reply_of(FIRST_CALL))
    assert names(view.table.ranking(0)) == ["node-a", "node-b", "node-c"]
    assert names(view.table.ranking(1)) == ["node-c", "node-a", "node-b"]
    assert names(view.table.ranking(2)) == ["node-b", "node-a", "node-c"]
    owner = ring_owner_of(view, "app", 0)
    assert owner is not None and owner.id == "node-a"
    owner = ring_owner_of(view, "app", 2)
    assert owner is not None and owner.id == "node-a", "node-b is down and keeps its rank"
    assert ring_owner_of(view, "logs", 2) is None, "one copy, held by a down member"
    owner = ring_owner_of(view, "logs", 1)
    assert owner is not None and owner.id == "node-c"
    assert ring_owner_of(view, "nowhere", 0) is None, "a database the view does not list"


def test_a_single_node_a_witness_and_a_current_view_decode_as_the_rows_say() -> None:
    single = decode_ring_topology(reply_of(SINGLE_NODE))
    assert (single.epoch, single.state_seq) == (1, 3)
    assert names(single.members) == ["node-a"]
    assert names(single.table.ranking(8191)) == ["node-a"]
    assert single.witnesses == []
    witness = decode_ring_topology(reply_of(WITNESS))
    assert names(witness.members) == ["node-a", "node-b"]
    assert names(witness.witnesses) == ["node-w"]
    assert "node-w" not in names(witness.table.ranking(0)), "a witness is never ranked"
    current = decode_ring_topology(reply_of(CURRENT))
    assert (current.epoch, current.state_seq, current.unchanged) == (4, 9, True)
    assert current.members == [] and current.table.ranking(0) == []


def test_the_refusal_of_a_session_with_no_identity_is_an_error_frame_permission_denied() -> None:
    assert decode_ring_error_frame(reply_of(REFUSED_SESSION)).code == 3


def test_the_ten_refused_reply_rows_are_refused_and_the_widened_integer_is_read() -> None:
    for row in REFUSED_REPLIES:
        if row["name"] == WIDENED:
            continue
        with pytest.raises(ProtocolError):
            decode_ring_topology(bytes.fromhex(row["response"]["payload_hex"]))
    widened = decode_ring_topology(reply_of(WIDENED))
    assert widened.databases and widened.databases[0].rf >= 1, "the row's rf, written wider"


# ---- the twelve refused replies, by name -------------------------------------------------------


def nested_arrays(levels: int) -> bytes:
    if levels == 0:
        return rawbson.document()
    return rawbson.document(rawbson.element(0x04, "0", nested_arrays(levels - 1)))


def nested(levels: int) -> bytes:
    if levels == 0:
        return rawbson.document()
    return rawbson.document(rawbson.element(0x03, "a", nested(levels - 1)))


def with_parts(**change: Any) -> bytes:
    return reply_document(dataclasses.replace(first_call_parts(), **change))


TWO_MEMBERS = blob_of(member_row(2, 1, "node-a", "d:1", ""), member_row(2, 1, "node-b", "d:1", ""))

REFUSED_BY_NAME: list[tuple[str, str, Callable[[], bytes]]] = [
    (
        "a payload that is not a document",
        "payload",
        lambda: b"not a document, not even close to one",
    ),
    (
        "a payload nested past the four levels a reply has",
        "payload",
        lambda: with_parts(extra=[rawbson.element(0x03, "zz", nested(4))]),
    ),
    ("a negative epoch", "epoch", lambda: with_parts(epoch=int64_of(-1))),
    ("a negative state_seq", "state_seq", lambda: with_parts(state_seq=int64_of(-1))),
    ("voters past 2147483647", "voters", lambda: with_parts(voters=int64_of(2147483648))),
    (
        "unchanged with a members blob beside it",
        "unchanged",
        lambda: reply_document(
            ReplyParts(
                epoch=int64_of(4), state_seq=int64_of(9), unchanged=True, members=TWO_MEMBERS
            )
        ),
    ),
    ("a full reply with no members", "members", lambda: with_parts(members=None)),
    ("a full reply with no table", "table", lambda: with_parts(table=None)),
    (
        "members out of order",
        "members",
        lambda: with_parts(
            members=blob_of(
                member_row(2, 1, "node-b", "d:1", ""), member_row(2, 1, "node-a", "d:1", "")
            )
        ),
    ),
    ("an empty witnesses blob", "witnesses", lambda: with_parts(witnesses=blob_of())),
    (
        "a table one byte short",
        "table",
        lambda: with_parts(table=table_of(rotation(3))[: 8192 * 4 - 1]),
    ),
    (
        "database ids that do not ascend from 1",
        "databases",
        lambda: with_parts(databases=[database_row("app", 2, 1), database_row("logs", 1, 1)]),
    ),
]


def test_twelve_refused_replies_are_refused_by_name_each_saying_which_member_is_wrong() -> None:
    assert len(REFUSED_BY_NAME) == 12
    for label, member, build in REFUSED_BY_NAME:
        with pytest.raises(ProtocolError) as refusal:
            decode_ring_topology(build())
        message = refusal.value.message
        assert message.startswith(f"{member}:"), f"{label}: {message}"
        assert "Report this reply" in message, label


def refused(payload: bytes, member: str, label: str) -> None:
    with pytest.raises(ProtocolError) as refusal:
        decode_ring_topology(payload)
    assert refusal.value.message.startswith(f"{member}:"), f"{label}: {refusal.value.message}"


def test_the_other_bounds_a_reply_is_held_to_are_refused_too() -> None:
    whole = with_parts()
    refused(whole[:-3], "payload", "a reply cut short")
    refused(whole + b"\x00", "payload", "a byte after the document")
    refused(b"", "payload", "no bytes")
    refused(
        with_parts(extra=[rawbson.element(0x03, "zz", nested(4))]), "payload", "a depth of five"
    )
    refused(
        with_parts(extra=[rawbson.element(0x04, "zz", nested_arrays(4))]),
        "payload",
        "arrays nest as documents do",
    )
    refused(
        with_parts(extra=[rawbson.element(0x01, "zz", bytes(3))]), "payload", "a value cut short"
    )
    refused(with_parts(extra=[bytes([0x42, 0x7A, 0])]), "payload", "a type no BSON has")
    refused(with_parts(epoch=None), "epoch", "no epoch")
    refused(with_parts(state_seq=None), "state_seq", "no state_seq")
    refused(with_parts(voters=int32_of(-1)), "voters", "negative voters")
    refused(with_parts(members=b""), "members", "an empty members blob")
    refused(with_parts(table=b""), "table", "an empty table")
    refused(
        with_parts(witnesses=blob_of(member_row(2, 1, "node-a", "d:1", ""))),
        "witnesses",
        "a witness that is also ranked",
    )
    refused(
        with_parts(
            witnesses=blob_of(
                member_row(2, 1, "node-x", "d:1", ""), member_row(2, 1, "node-w", "d:1", "")
            )
        ),
        "witnesses",
        "witnesses out of order",
    )
    base = ReplyParts(epoch=int64_of(4), state_seq=int64_of(9), unchanged=True)
    refused(
        reply_document(dataclasses.replace(base, voters=int32_of(1))),
        "unchanged",
        "unchanged with voters",
    )
    refused(
        reply_document(dataclasses.replace(base, databases=[])),
        "unchanged",
        "unchanged with databases",
    )
    refused(with_parts(databases=[database_row("", 1, 1)]), "databases", "an empty name")
    refused(with_parts(databases=[database_row("d" * 1022, 1, 1)]), "databases", "1022 bytes")
    refused(with_parts(databases=[database_row("app", 0, 1)]), "databases", "an id of 0")
    refused(with_parts(databases=[database_row("app", 1, 0)]), "databases", "a factor of 0")
    refused(
        with_parts(databases=[database_row("app", 1, int64_of(2147483648))]),
        "databases",
        "a factor past 2147483647",
    )
    refused(
        with_parts(databases=[database_row("app", 1, 1), database_row("app", 2, 1)]),
        "databases",
        "a name listed twice",
    )
    refused(
        with_parts(extra=[rawbson.element(0x10, "epoch", rawbson.int32(5))]),
        "epoch",
        "a member named twice",
    )


def test_a_binary_member_of_a_subtype_but_0_is_refused() -> None:
    members = blob_of(member_row(2, 1, "node-a", "d:1", ""))
    tagged = rawbson.element(0x05, "members", rawbson.int32(len(members)) + b"\x80" + members)
    refused(
        with_parts(members=None, extra=[tagged]),
        "members",
        "a binary of a user subtype",
    )


def test_a_database_name_of_1021_bytes_and_a_limit_id_and_factor_are_taken() -> None:
    view = decode_ring_topology(
        with_parts(
            databases=[
                database_row("d" * 1021, 7, int64_of(2147483647)),
                database_row("é", 9223372036854775807, 1),
            ]
        )
    )
    assert len(view.databases) == 2
    assert view.databases[0].rf == 2147483647
    assert view.databases[1].id == 9223372036854775807
    assert decode_ring_topology(with_parts(databases=None)).databases == []
    full = with_parts(epoch=int64_of(0), state_seq=int64_of(0), voters=int64_of(2147483647))
    assert decode_ring_topology(full).voters == 2147483647


# ---- what a server one version ahead may send --------------------------------------------------


def summary(view: RingTopology) -> tuple[object, ...]:
    return (
        view.epoch,
        view.state_seq,
        view.unchanged,
        view.members,
        view.witnesses,
        view.voters,
        view.databases,
        names(view.table.ranking(0)),
    )


def test_an_unknown_member_and_every_integer_width_give_the_same_view() -> None:
    plain = decode_ring_topology(with_parts())
    for wide in (int32_of, int64_of, double_of):
        varied = reply_document(
            dataclasses.replace(
                first_call_parts(),
                epoch=wide(4),
                state_seq=wide(9),
                voters=wide(3),
                databases=[
                    dataclasses.replace(database_row("app", 1, 2), id=wide(1), rf=wide(2)),
                    dataclasses.replace(database_row("logs", 2, 1), id=wide(2), rf=wide(1)),
                ],
                extra=[
                    rawbson.element(0x02, "zz", rawbson.int32(2) + b"x\x00"),
                    rawbson.element(0x05, "yy", rawbson.int32(1) + b"\x00\x07"),
                ],
            )
        )
        assert summary(decode_ring_topology(varied)) == summary(plain)
    for row in (FIRST_CALL, SINGLE_NODE, CURRENT, WITNESS):
        decode_ring_topology(reply_of(row))


def test_a_number_that_is_not_a_whole_number_or_not_a_number_is_refused_naming_its_member() -> None:
    refused(with_parts(epoch=double_of(4.5)), "epoch", "a fraction")
    text_epoch = rawbson.element(0x02, "epoch", rawbson.int32(2) + b"4\x00")
    refused(with_parts(epoch=None, extra=[text_epoch]), "epoch", "text")
    not_binary = rawbson.element(0x10, "members", rawbson.int32(1))
    refused(with_parts(members=None, extra=[not_binary]), "members", "an int for a blob")
