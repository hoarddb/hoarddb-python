# SPDX-License-Identifier: Apache-2.0
"""The pieces every RING_KEYED payload starts with: the 20-byte prologue, the class byte, the
40-byte header and the encoded document id, plus the uvarint the member and slot tables use. The
frozen ring-inputs rows are the reference: each keyed row's payload begins with exactly these bytes.
"""

from __future__ import annotations

import pytest

import ringvec
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._primitives import (
    Header,
    Prologue,
    decode_prologue,
    decode_string_id,
    encode_header,
    encode_prologue,
    encode_string_id,
    encode_uvarint,
    read_uvarint,
)

KEYED_ROWS = [
    row
    for row in ringvec.load_ring_inputs()["rows"]
    if row["opcode"] == 220 and ("write" in row["input"] or "read" in row["input"])
]


def test_the_keyed_rows_are_there_to_be_replayed() -> None:
    assert len(KEYED_ROWS) >= 40, f"expected the keyed rows of the corpus, found {len(KEYED_ROWS)}"


def test_prologue_header_and_id_rows_encode_to_their_bytes() -> None:
    string_ids = 0
    for row in KEYED_ROWS:
        form = row["input"].get("write") or row["input"]["read"]
        prologue: dict[str, int] = row["input"].get("prologue") or {}
        payload = bytes.fromhex(row["payload_hex"])
        where = f"row {row['row']!r}"

        written = encode_prologue(
            Prologue(
                epoch=prologue.get("epoch", 0),
                state_seq=prologue.get("state_seq", 0),
                deadline_ms=prologue.get("deadline_ms", 0),
            )
        )
        assert written == payload[:20], f"{where}: prologue"

        assert payload[20] == form["class"], f"{where}: class byte follows the prologue"

        header = encode_header(
            Header(
                bucket_id=form["bucket_id"],
                decl_version=form["decl_version"],
                schema_seen=form["schema_seen"],
            )
        )
        assert len(header) == 40
        assert header == payload[21:61], f"{where}: header"

        raw_id = bytes.fromhex(form["id_hex"])
        assert payload[61 : 61 + len(raw_id)] == raw_id, f"{where}: the id follows the header"
        # The corpus also holds ids of other tags; the driver writes and reads string ids only.
        if raw_id[0] == 0x50:
            decoded = decode_string_id(raw_id)
            assert decoded.width == len(raw_id), f"{where}: the id is one component"
            assert encode_string_id(decoded.id) == raw_id, f"{where}: the id re-encodes"
            string_ids += 1
    assert string_ids >= 30, f"only {string_ids} string ids were replayed"


def test_the_prologue_reads_back_what_it_wrote_and_a_short_one_is_refused() -> None:
    data = encode_prologue(Prologue(epoch=4, state_seq=9, deadline_ms=5000))
    assert data.hex() == "0000000000000004000000000000000900001388"
    assert decode_prologue(data) == Prologue(epoch=4, state_seq=9, deadline_ms=5000)
    with pytest.raises(ProtocolError):
        decode_prologue(data[:19])


def test_the_prologue_and_the_header_refuse_what_a_counter_cannot_hold() -> None:
    with pytest.raises(InvalidArgumentError):
        encode_prologue(Prologue(epoch=-1, state_seq=0, deadline_ms=0))
    with pytest.raises(InvalidArgumentError):
        encode_prologue(Prologue(epoch=0, state_seq=2**64, deadline_ms=0))
    with pytest.raises(InvalidArgumentError):
        encode_prologue(Prologue(epoch=0, state_seq=0, deadline_ms=2**32))
    with pytest.raises(InvalidArgumentError, match="epoch"):
        encode_prologue(Prologue(epoch=1.5, state_seq=0, deadline_ms=0))  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError, match="epoch"):
        encode_prologue(Prologue(epoch=True, state_seq=0, deadline_ms=0))
    with pytest.raises(InvalidArgumentError, match="declaration version"):
        encode_header(Header(bucket_id=1, decl_version=-1, schema_seen=0))
    with pytest.raises(InvalidArgumentError):
        encode_header(Header(bucket_id=1, decl_version=0, schema_seen=2**63))
    with pytest.raises(InvalidArgumentError, match="bucket id"):
        encode_header(Header(bucket_id=2**64, decl_version=0, schema_seen=0))


def test_a_client_header_ends_in_a_zero_prev_end_because_only_the_ordering_node_sets_it() -> None:
    header = encode_header(Header(bucket_id=0xFFFFFFFFFFFFFFFF, decl_version=1, schema_seen=2))
    assert header.hex() == "ffffffffffffffff00000000000000010000000000000002" + "00" * 16


def test_a_string_id_is_the_tag_0x50_the_bytes_with_each_zero_as_00ff_then_0000() -> None:
    assert encode_string_id("Ada").hex() == "504164610000"
    assert encode_string_id("a\x00b").hex() == "506100ff620000"
    assert encode_string_id("").hex() == "500000"
    assert encode_string_id("é").hex() == "50c3a90000"


def test_an_id_may_take_1024_bytes_encoded_and_not_one_more_each_zero_counting_two() -> None:
    assert len(encode_string_id("a" * 1021)) == 1024
    with pytest.raises(InvalidArgumentError, match="1024"):
        encode_string_id("a" * 1022)
    assert len(encode_string_id("\x00" * 510)) == 1 + 1020 + 2
    with pytest.raises(InvalidArgumentError):
        encode_string_id("\x00" * 511)


def test_an_id_that_is_not_text_is_refused_before_any_byte_is_written() -> None:
    with pytest.raises(InvalidArgumentError, match="UTF-8"):
        encode_string_id("\ud800")
    with pytest.raises(InvalidArgumentError):
        encode_string_id(5)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("what", "hex_text"),
    [
        ("empty", ""),
        ("another tag", "200000"),
        ("no terminator", "5041"),
        ("a zero then nothing", "504100"),
        ("a zero then a stray byte", "5000010000"),
        ("bytes that are not UTF-8", "50ff0000"),
    ],
)
def test_every_malformed_id_is_refused(what: str, hex_text: str) -> None:
    with pytest.raises(ProtocolError):
        decode_string_id(bytes.fromhex(hex_text))
    assert what


def test_an_id_is_read_back() -> None:
    assert decode_string_id(bytes.fromhex("504164610000ee")) == ("Ada", 6)
    assert decode_string_id(bytes.fromhex("506100ff620000")) == ("a\x00b", 7)


def test_an_id_with_no_end_inside_its_cap_is_refused() -> None:
    with pytest.raises(ProtocolError):
        decode_string_id(bytes([0x50, *([0x41] * 1030), 0, 0]))


@pytest.mark.parametrize(
    ("value", "hex_text"),
    [
        (0, "00"),
        (1, "01"),
        (127, "7f"),
        (128, "8001"),
        (300, "ac02"),
        (16383, "ff7f"),
        (16384, "808001"),
        (2**53 - 1, "ffffffffffffff0f"),
        (2**64 - 1, "ffffffffffffffffff01"),
    ],
)
def test_a_uvarint_is_the_shortest_form_of_its_number(value: int, hex_text: str) -> None:
    assert encode_uvarint(value).hex() == hex_text
    assert read_uvarint(bytes.fromhex(hex_text), 0) == (value, len(hex_text) // 2)


def test_a_uvarint_is_read_from_where_it_starts_and_the_next_member_is_left_alone() -> None:
    assert read_uvarint(bytes.fromhex("eeac02ff"), 1) == (300, 2)


@pytest.mark.parametrize(
    ("what", "hex_text"),
    [
        ("a padded zero", "8000"),
        ("a padded one", "818000"),
        ("cut off", "80"),
        ("empty", ""),
        ("eleven bytes", "ffffffffffffffffffff01"),
        ("past 64 bits", "ffffffffffffffffff02"),
    ],
)
def test_a_uvarint_that_is_not_the_shortest_form_is_cut_off_or_overflows_is_refused(
    what: str, hex_text: str
) -> None:
    with pytest.raises(ProtocolError):
        read_uvarint(bytes.fromhex(hex_text), 0)
    assert what


def test_a_uvarint_writer_refuses_what_it_cannot_hold() -> None:
    for bad in (-1, 1.5, 2**64, True):
        with pytest.raises(InvalidArgumentError):
            encode_uvarint(bad)  # type: ignore[arg-type]
