# SPDX-License-Identifier: Apache-2.0
"""The members blob and the slot table of a topology reply. Every length is checked against the
bytes left before anything is made from it, every number is the shortest form of its varint, and a
refusal names the member of the reply that is wrong. The rows of the corpus are the reference for
what a good reply holds; the bytes of a bad one are written here by hand."""

from __future__ import annotations

import tracemalloc
from collections.abc import Callable
from functools import partial

import pytest

from hoarddb.errors import ProtocolError
from hoarddb.ring._members import RingMember, decode_ring_members, dial_address
from hoarddb.ring._slot_table import decode_ring_slot_table
from ringtopology import blob_of, member_row, rotation, table_of, uvarint


def node(member_id: str, state: int = 2, flags: int = 1) -> bytes:
    return member_row(state, flags, member_id, "192.0.2.1:4433", "")


def refused_as(run: Callable[[], object], member: str, label: str) -> None:
    with pytest.raises(ProtocolError) as refusal:
        run()
    message = refusal.value.message
    assert message.startswith(f"{member}:"), f"{label}: {message}"
    assert "Report this reply" in message, label


def test_a_members_blob_decodes_to_its_members() -> None:
    members = decode_ring_members(
        blob_of(
            member_row(2, 1, "node-a", "192.0.2.1:4433", "a.example:7434"),
            member_row(3, 0, "node-b", "192.0.2.2:4433", ""),
            member_row(4, 1, "node-c", "c:1", "c.example:2"),
        )
    )
    assert members == [
        RingMember("node-a", "active", True, "192.0.2.1:4433", "a.example:7434"),
        RingMember("node-b", "down", False, "192.0.2.2:4433", ""),
        RingMember("node-c", "leaving", True, "c:1", "c.example:2"),
    ]


def test_a_members_blob_is_refused_for_each_way_the_node_refuses_one_naming_the_members() -> None:
    valid = node("node-a")
    one = blob_of(valid)
    cases: list[tuple[str, bytes]] = [
        ("the count is not the shortest varint", b"\x81\x00" + valid),
        ("the count is above 65535", uvarint(65536) + bytes(10)),
        ("the count is more than the bytes after it can hold", b"\x05" + valid),
        ("the state byte is 0", blob_of(node("node-a", 0))),
        ("the state is joining", blob_of(node("node-a", 1))),
        ("the state is dead", blob_of(node("node-a", 5))),
        ("the state byte is above 5", blob_of(node("node-a", 6))),
        ("flags bit 1 is set", blob_of(node("node-a", 2, 0x02))),
        ("flags bit 7 is set", blob_of(node("node-a", 2, 0x80))),
        ("the id is empty", blob_of(member_row(2, 1, "", "192.0.2.1:4433", ""))),
        ("the id is 257 bytes", blob_of(member_row(2, 1, "n" * 257, "192.0.2.1:4433", ""))),
        ("the id is not UTF-8", blob_of(member_row(2, 1, b"n\xff", "192.0.2.1:4433", ""))),
        ("the data address is empty", blob_of(member_row(2, 1, "node-a", "", ""))),
        ("the data address is 257 bytes", blob_of(member_row(2, 1, "node-a", "d" * 257, ""))),
        (
            "the data address holds a NUL",
            blob_of(member_row(2, 1, "node-a", "192.0.2.1\0:4433", "")),
        ),
        ("the data address is not UTF-8", blob_of(member_row(2, 1, "node-a", b"1\xff", ""))),
        ("the client address is 257 bytes", blob_of(member_row(2, 1, "node-a", "d:1", "c" * 257))),
        (
            "the client address holds a NUL",
            blob_of(member_row(2, 1, "node-a", "d:1", "a.example\0:7434")),
        ),
        ("the client address is not UTF-8", blob_of(member_row(2, 1, "node-a", "d:1", b"a\xff"))),
        ("the ids are out of order", blob_of(node("node-b"), valid)),
        ("an id is listed twice", blob_of(valid, valid)),
        ("a byte follows the last member", one + b"\x00"),
        ("a member is cut short", one[:-3]),
        ("the count has no member", b"\x01"),
        ("the blob is empty", b""),
    ]
    for name, blob in cases:
        refused_as(partial(decode_ring_members, blob), "members", name)


def test_a_member_at_its_limits_is_taken_and_a_huge_claim_is_refused_before_any_is_made() -> None:
    long = member_row(2, 1, "n" * 256, "d" * 256, "c" * 256)
    assert len(decode_ring_members(blob_of(long))[0].id) == 256
    refused_as(
        lambda: decode_ring_members(uvarint(65535) + bytes(100)),
        "members",
        "a claim the bytes cannot hold",
    )


def test_a_member_is_dialled_at_its_client_address_and_at_nothing_when_that_is_not_usable() -> None:
    def dial(client_addr: str) -> str:
        return dial_address(RingMember("n", "active", True, "d:1", client_addr))

    for address in ("a.example:7434", "[2001:db8::1]:7434", "a.example:65535", "127.0.0.1:1"):
        assert dial(address) == address, address
    unusable = [
        "",
        "a.example",
        "a.example:0",
        "a.example:65536",
        "x@a.example:7434",
        ":7434",
        "a.example:7434 ",
        "a.example:7434/x",
        "0.0.0.0:7434",
        "[::]:7434",
        "[::ffff:0.0.0.0]:7434",
        "a.example:7x",
        "a%b:1",
        "a.example:",
    ]
    for address in unusable:
        assert dial(address) == "", repr(address)


# ---- the table ---------------------------------------------------------------------------------


def named(count: int) -> list[RingMember]:
    return decode_ring_members(blob_of(*(node(f"node-{index:05d}") for index in range(count))))


def test_a_table_ranks_every_slot_best_first_for_3_members_and_for_130() -> None:
    for count in (3, 130):
        members = named(count)
        table = decode_ring_slot_table(table_of(rotation(count)), members)
        for slot in (0, 1, 4962, 8191):
            ranking = table.ranking(slot)
            assert len(ranking) == count
            for place, member in enumerate(ranking):
                assert member.id == members[(slot + place) % count].id, f"slot {slot} {place}"
        assert table.ranking(8192) == []
        assert table.ranking(65535) == []


def test_the_copies_are_the_first_names_of_the_ranking_and_the_owner_the_first_not_down() -> None:
    members = decode_ring_members(blob_of(node("a", 3), node("b"), node("c")))
    table = decode_ring_slot_table(table_of(lambda _: [0, 1, 2]), members)
    assert [member.id for member in table.copies(5, 2)] == ["a", "b"]
    assert [member.id for member in table.copies(5, 9)] == ["a", "b", "c"], "a factor past it"
    assert table.copies(5, 0) == [], "a factor under 1 has no copies"
    owner = table.owner(5, 2)
    assert owner is not None and owner.id == "b"
    assert table.owner(5, 1) is None, "a copy set that is all down has no owner"
    assert table.owner(8192, 2) is None
    assert table.owner(5, 0) is None


def test_a_table_of_no_members_is_8192_zero_counts_and_nothing_else() -> None:
    table = decode_ring_slot_table(bytes(8192), [])
    assert table.ranking(0) == []
    assert table.copies(0, 2) == []
    assert table.owner(0, 1) is None
    for length in (8191, 8193):
        refused_as(partial(decode_ring_slot_table, bytes(length), []), "table", str(length))


def test_a_table_is_refused_for_each_way_the_node_refuses_one_naming_the_table() -> None:
    members = named(3)
    good = table_of(rotation(3))

    def with_row(slot: int, row: list[int]) -> bytes:
        return table_of(lambda at: row if at == slot else rotation(3)(at))

    wide = named(130)
    good_wide = table_of(rotation(130))
    cases: list[tuple[str, list[RingMember], bytes]] = [
        ("shorter than a count and a rank for each slot", members, good[: 8192 * 4 - 1]),
        ("a byte follows slot 8191", members, good + b"\x00"),
        ("a slot lists fewer names than the members", members, with_row(7, [0, 1])),
        ("a slot lists more names than the members", members, with_row(7, [0, 1, 2, 0])),
        ("a rank index is not below the member count", members, with_row(7, [0, 1, 3])),
        ("a rank index is twice in a slot", members, with_row(7, [0, 1, 1])),
        ("a count is not the shortest varint", members, b"\x83\x00" + good[1:]),
        (
            "a rank index is not the shortest varint",
            members,
            b"\x03\x80\x00\x01\x02" + good[4:],
        ),
        ("the table is empty", members, b""),
        ("a wide table ends one byte early", wide, good_wide[:-1]),
        ("a wide table ends inside a two-byte rank index", wide, good_wide[:-1] + b"\x80"),
        ("a byte follows a wide table", wide, good_wide + b"\x00"),
    ]
    for name, listed, table in cases:
        refused_as(partial(decode_ring_slot_table, table, listed), "table", name)


def test_a_table_that_cannot_fit_its_members_is_refused_by_its_length_before_the_ranks() -> None:
    members = [RingMember(f"m{index}", "active", False, "d:1", "") for index in range(65535)]
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        refused_as(lambda: decode_ring_slot_table(bytes(1024), members), "table", "65535 and 1 KiB")
        grown = tracemalloc.get_traced_memory()[0] - before
    finally:
        tracemalloc.stop()
    assert grown < 1 << 20, "nothing the size of 8192 ranks for each member is made first"
    refused_as(
        lambda: decode_ring_slot_table(bytes(1 << 20), [*members, members[0]]),
        "table",
        "65536 members",
    )
