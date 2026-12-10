# SPDX-License-Identifier: Apache-2.0
"""The placement key and the slot of a document. A wrong slot reads and writes the wrong owner with
no error, so the hand-written xxHash64 is held to the published answers and the placement to the 64
rows the server generated with its own placement code; the copies and the owner of each row are
held through a slot table that ranks the row's members as the row says."""

from __future__ import annotations

import ringvec
from hoarddb.ring._members import decode_ring_members
from hoarddb.ring._primitives import encode_string_id
from hoarddb.ring._slot import ring_placement_key, ring_slot, ring_xxh64
from hoarddb.ring._slot_table import decode_ring_slot_table
from ringtopology import blob_of, member_row, table_of


def counting(length: int) -> bytes:
    return bytes(range(length))


def test_xxh64_seed_0_gives_the_published_answers_on_every_path_of_the_algorithm() -> None:
    answers = [
        ("empty", b"", 0xEF46DB3751D8E999),
        ("the letter a", b"a", 0xD24EC4F1A98C6E5B),
        ("1 counting byte", counting(1), 0xE934A84ADB052768),
        ("3 counting bytes", counting(3), 0xE5C7BB4533BC65DD),
        ("4 counting bytes", counting(4), 0xFFCED8604453CC1E),
        ("8 counting bytes", counting(8), 0x884A173614B81B8D),
        ("31 counting bytes", counting(31), 0xC346D2B59B4D8EE1),
        ("32 counting bytes", counting(32), 0xCBF59C5116FF32B4),
        ("33 counting bytes", counting(33), 0x0C535D1ACAFB8EAD),
        ("64 counting bytes", counting(64), 0xF7C67301DB6713F0),
        ("100 counting bytes", counting(100), 0x6AC1E58032166597),
    ]
    for name, data, want in answers:
        assert ring_xxh64(data) == want, name


def test_the_placement_key_puts_a_length_in_front_of_the_database_and_the_bucket() -> None:
    key = ring_placement_key("app", "Person", encode_string_id("p1"))
    assert key.hex() == "0361707006506572736f6e5070310000"
    assert ring_placement_key("ab", "c", b"\x10") != ring_placement_key("a", "bc", b"\x10")


def test_the_slot_is_the_top_13_bits_of_the_hash_for_the_six_rows_the_server_freezes() -> None:
    rows = [
        ("app.Person p1", "app", "Person", encode_string_id("p1"), 4962),
        ("app.Users ada", "app", "Users", encode_string_id("ada"), 5737),
        ("app.Users with a null id", "app", "Users", b"\x10", 4259),
        ("empty database and bucket", "", "", encode_string_id("x"), 1089),
        ("a and bc with a null id", "a", "bc", b"\x10", 16),
        ("ab and c with a null id", "ab", "c", b"\x10", 7264),
    ]
    for name, database, bucket, encoded_id, slot in rows:
        assert ring_slot(database, bucket, encoded_id) == slot, name
    for index in range(2000):
        assert ring_slot("app", "Users", encode_string_id(f"key-{index}")) < 8192


def test_a_database_name_over_127_bytes_has_a_two_byte_length_and_text_is_hashed_as_utf8() -> None:
    key = ring_placement_key("d" * 200, "b", b"\x10")
    assert list(key[:2]) == [0xC8, 0x01]
    assert ring_placement_key("é", "b", b"\x10")[0] == 2, "two bytes of UTF-8, not one character"


def test_every_placement_of_ring_routing_lands_in_the_servers_slot() -> None:
    placements = ringvec.load_ring_routing()["placements"]
    assert len(placements) == 64
    for row, placement in enumerate(placements):
        encoded = encode_string_id(placement["id"])
        where = f"placement {row}: the id {placement['id']}"
        assert encoded.hex() == placement["encoded_id_hex"], where
        slot = ring_slot(
            placement["database"], placement["bucket"], bytes.fromhex(placement["encoded_id_hex"])
        )
        assert slot == placement["slot"], where


def test_the_copies_and_the_owner_of_every_placement_follow_from_a_table_of_its_copies() -> None:
    routing = ringvec.load_ring_routing()
    states = {member["id"]: member["state"] for member in routing["members"]}
    ids = [member["id"] for member in routing["members"]]
    assert ids == sorted(ids), "the members are listed by id, as a members blob is"
    members = decode_ring_members(
        blob_of(
            *(
                member_row(3 if states[name] == "down" else 2, 1, name, f"{name}:4433", "")
                for name in ids
            )
        )
    )
    factor = {database["name"]: database["rf"] for database in routing["databases"]}
    for row, placement in enumerate(routing["placements"]):
        first = [ids.index(name) for name in placement["copies"]]
        ranked = first + [index for index in range(len(ids)) if index not in first]

        def row_of(
            slot: int, placement: dict[str, object] = placement, ranked: list[int] = ranked
        ) -> list[int]:
            return ranked if slot == placement["slot"] else list(range(len(ids)))

        table = decode_ring_slot_table(table_of(row_of), members)
        replicas = factor[placement["database"]]
        copies = [member.id for member in table.copies(placement["slot"], replicas)]
        assert copies == placement["copies"], f"placement {row}: copies"
        owner = table.owner(placement["slot"], replicas)
        assert (owner.id if owner is not None else "") == placement["owner"], (
            f"placement {row}: owner (none is empty)"
        )
