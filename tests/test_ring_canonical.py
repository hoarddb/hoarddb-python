# SPDX-License-Identifier: Apache-2.0
"""Canonical documents: the table-driven writer and reader of the BSON bodies of RING_LIST,
RING_COUNT and the reply, from the member tables of ring-constants.json. Requests are written
strictly and a reply is read strictly except for one thing: a top-level member the table does not
know is skipped, so a server one version ahead can add an optional member. The frozen rows are the
reference.

Python has one int, so Node's "an int64 the reader cannot hold exactly is a bigint" is simply an
int, and a bigint where an int32 belongs is a bool here (the wrong type that Python can spell).
"""

from __future__ import annotations

from typing import Any

import pytest

import ejson
import rawbson
import ringvec
import vectors
from hoarddb._bson import serialize
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._canonical import (
    RingCountRequest,
    RingListRequest,
    encode_ring_count,
    encode_ring_list,
    read_canonical,
    write_canonical,
)

INPUTS = ringvec.load_ring_inputs()
ROWS = vectors.driver_vectors()


def bson_of(form: Any) -> bytes:
    """An Extended JSON document of a row as the BSON bytes of the values it names."""
    return serialize(ejson.to_python(form))


def list_request_of(form: dict[str, Any]) -> RingListRequest:
    """The list form of a ring-inputs row as the request the encoder takes."""
    members = dict(form)
    if "filter" in members:
        members["filter"] = bson_of(members["filter"])
    if "cursor_hex" in members:
        members["cursor"] = bytes.fromhex(members.pop("cursor_hex"))
    if "expand" in members:
        members["expand"] = [
            {**entry, **({"where": bson_of(entry["where"])} if "where" in entry else {})}
            for entry in members["expand"]
        ]
    return RingListRequest(**members)


def count_request_of(form: dict[str, Any]) -> RingCountRequest:
    members = dict(form)
    if "filter" in members:
        members["filter"] = bson_of(members["filter"])
    return RingCountRequest(**members)


LIST_ROWS = [row for row in INPUTS["rows"] if row["opcode"] == 218]
COUNT_ROWS = [row for row in INPUTS["rows"] if row["opcode"] == 219]


def test_the_list_and_count_rows_are_there_to_be_replayed() -> None:
    assert len(LIST_ROWS) >= 7
    assert len(COUNT_ROWS) >= 2


def test_every_ring_list_and_ring_count_request_row_writes_its_payload_hex() -> None:
    for row in LIST_ROWS:
        written = encode_ring_list(list_request_of(row["input"]["list"]))
        assert written.hex() == row["payload_hex"], row["row"]
    for row in COUNT_ROWS:
        written = encode_ring_count(count_request_of(row["input"]["count"]))
        assert written.hex() == row["payload_hex"], row["row"]


def test_every_accepted_request_row_reads_back_and_writes_again_to_the_same_bytes() -> None:
    for row in [*LIST_ROWS, *COUNT_ROWS]:
        document = "ringListDoc" if row["opcode"] == 218 else "ringCountDoc"
        read = read_canonical(document, bytes.fromhex(row["payload_hex"]), "request")
        assert write_canonical(document, read).hex() == row["payload_hex"], row["row"]


def is_ring_refusal(row: dict[str, Any], direction: str) -> bool:
    refusal: dict[str, Any] = row.get("refuse") or {}
    return bool(row["group"] == "ring" and row["kind"] == "refuse") and (
        refusal.get("direction") == direction
    )


# The refuse rows of direction request whose request is a list or a count.
REFUSED_REQUESTS = [
    row
    for row in ROWS
    if is_ring_refusal(row, "request") and row["request"]["opcode"] in (218, 219)
]
# The refuse rows of direction reply that carry the bytes of a reply.
REFUSED_REPLIES = [
    row
    for row in ROWS
    if is_ring_refusal(row, "reply")
    and row["response"]["opcode"] == 223
    and row["name"].startswith("ring reply refused")
]


def test_the_refused_list_and_count_rows_are_the_thirteen_of_the_corpus() -> None:
    assert len(REFUSED_REQUESTS) == 13


def test_every_refused_list_and_count_row_is_refused_by_writer_or_reader() -> None:
    intents = {intent["row"]: intent for intent in INPUTS["intents"]}
    from_intent = 0
    for row in REFUSED_REQUESTS:
        request = row["request"]
        intent = intents.get(row["name"])
        if intent is not None:
            from_intent += 1
            assert intent["payload_hex"] == request["payload_hex"], (
                f"{row['name']}: the intent is for this row"
            )
            with pytest.raises(InvalidArgumentError):
                encode_ring_list(list_request_of(intent["intent"]["list"]))
        else:
            document = "ringListDoc" if request["opcode"] == 218 else "ringCountDoc"
            with pytest.raises(ProtocolError):
                read_canonical(document, bytes.fromhex(request["payload_hex"]), "request")
    assert from_intent == 2, "two of the thirteen are requests a typed API can form"


def test_reply_refusals_are_refused_and_the_unknown_member_row_is_read_through() -> None:
    assert len(REFUSED_REPLIES) == 5
    for row in REFUSED_REPLIES:
        payload = bytes.fromhex(row["response"]["payload_hex"])
        if row["name"] == "ring reply refused: an extra member":
            # Held by the lenient-unknown-member rule: the Go driver and this one skip a member
            # they do not know.
            assert read_canonical("RingReplyDoc", payload, "reply") == {"served_by": "node-a"}
            with pytest.raises(ProtocolError):  # a strict reader refuses it
                read_canonical("RingReplyDoc", payload, "request")
            continue
        with pytest.raises(ProtocolError):
            read_canonical("RingReplyDoc", payload, "reply")


def test_an_unknown_reply_member_is_ignored_wherever_it_sits_and_the_known_ones_are_read() -> None:
    data = rawbson.document(
        rawbson.string_element("served_by", "node-a"),
        rawbson.element(0x10, "a_future_member", rawbson.int32(7)),
        rawbson.element(0x12, "epoch", bytes.fromhex("0400000000000000")),
        rawbson.element(0x03, "another", rawbson.document(rawbson.string_element("x", "y"))),
        rawbson.element(0x12, "state_seq", bytes.fromhex("0900000000000000")),
    )
    assert read_canonical("RingReplyDoc", data, "reply") == {
        "served_by": "node-a",
        "epoch": 4,
        "state_seq": 9,
    }


def test_an_unknown_reply_member_does_not_excuse_a_known_one_out_of_order_or_widened() -> None:
    out_of_order = rawbson.document(
        rawbson.element(0x12, "epoch", bytes.fromhex("0400000000000000")),
        rawbson.element(0x10, "future", rawbson.int32(1)),
        rawbson.string_element("served_by", "node-a"),
    )
    with pytest.raises(ProtocolError, match="order"):
        read_canonical("RingReplyDoc", out_of_order, "reply")
    widened = rawbson.document(
        rawbson.element(0x10, "future", rawbson.int32(1)),
        rawbson.element(0x12, "copies_confirmed", bytes.fromhex("0100000000000000")),
    )
    with pytest.raises(ProtocolError, match="copies_confirmed"):
        read_canonical("RingReplyDoc", widened, "reply")
    twice = rawbson.document(
        rawbson.string_element("served_by", "a"), rawbson.string_element("served_by", "b")
    )
    with pytest.raises(ProtocolError):
        read_canonical("RingReplyDoc", twice, "reply")


def test_a_reply_member_at_zero_is_read_when_it_is_a_pointer_and_refused_otherwise() -> None:
    count = rawbson.document(rawbson.element(0x12, "count", bytes(8)))
    assert read_canonical("RingReplyDoc", count, "reply") == {"count": 0}
    found = rawbson.document(rawbson.element(0x08, "found", b"\x00"))
    assert read_canonical("RingReplyDoc", found, "reply") == {"found": False}
    deduped = rawbson.document(rawbson.element(0x08, "deduped", b"\x00"))
    with pytest.raises(ProtocolError, match="deduped"):
        read_canonical("RingReplyDoc", deduped, "reply")


def test_an_int64_is_an_int_whatever_its_size() -> None:
    big = rawbson.document(rawbson.element(0x12, "epoch", bytes.fromhex("ffffffffffffff7f")))
    assert read_canonical("RingReplyDoc", big, "reply")["epoch"] == 2**63 - 1


def test_a_reader_refuses_what_is_not_one_whole_document() -> None:
    good = bytes.fromhex(LIST_ROWS[0]["payload_hex"])
    for bad in (good[:-3], good + b"\x00", b"", bytes([5, 0, 0, 0, 1])):
        with pytest.raises(ProtocolError):
            read_canonical("ringListDoc", bad, "request")
    with pytest.raises(ValueError, match="noSuchDoc"):
        read_canonical("noSuchDoc", good, "request")


def test_the_writer_writes_limit_0_because_the_wire_holds_it_as_a_pointer() -> None:
    zero = encode_ring_list(RingListRequest(database="app", bucket="User", limit=0)).hex()
    assert zero.endswith("106c696d6974000000000000"), f"limit 0 is written as int32: {zero}"
    negative = encode_ring_list(RingListRequest(database="app", bucket="User", limit=-1)).hex()
    assert "106c696d697400ffffffff" in negative, "a negative limit is carried to the node"


@pytest.mark.parametrize(
    ("member", "value"),
    [("epoch", 0), ("local", False), ("cursor", b""), ("expand", [])],
)
def test_the_writer_refuses_a_written_default_naming_the_member(member: str, value: Any) -> None:
    with pytest.raises(InvalidArgumentError) as raised:
        encode_ring_list(RingListRequest(database="app", bucket="User", **{member: value}))
    assert f'"{member}"' in raised.value.message
    assert "eave" in raised.value.message


def test_the_writer_refuses_a_written_default_on_the_admin_documents_too() -> None:
    with pytest.raises(InvalidArgumentError, match='"of"'):
        write_canonical("adminFieldDoc", {"name": "Age", "type": "int", "of": ""})
    # a required member is written at its zero
    write_canonical("adminShowDoc", {"cmd": "show_buckets", "database": ""})


@pytest.mark.parametrize(
    ("member", "value"),
    [
        ("limit", 2**31),
        ("limit", 1.5),
        ("limit", True),
        ("epoch", 1.5),
        ("local", 1),
        ("cursor", "abc"),
    ],
)
def test_the_writer_refuses_a_widened_integer_and_a_value_of_the_wrong_type_naming_the_member(
    member: str, value: Any
) -> None:
    with pytest.raises(InvalidArgumentError, match=f'"{member}"'):
        encode_ring_list(RingListRequest(database="app", bucket="User", **{member: value}))


def test_the_writer_refuses_names_and_fields_that_are_not_text() -> None:
    with pytest.raises(InvalidArgumentError, match="database name"):
        encode_ring_list(RingListRequest(database=5, bucket="User"))  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError, match="fields"):
        encode_ring_list(RingListRequest(database="app", bucket="User", fields=[1]))  # type: ignore[list-item]


def test_the_writer_refuses_an_unknown_member_and_a_missing_required_one() -> None:
    with pytest.raises(InvalidArgumentError, match='"sort"'):
        write_canonical("ringListDoc", {"database": "app", "bucket": "User", "sort": "x"})
    with pytest.raises(InvalidArgumentError, match='"bucket"'):
        write_canonical("ringListDoc", {"database": "app"})
    with pytest.raises(ValueError, match="noSuchDoc"):
        write_canonical("noSuchDoc", {})


def test_a_required_array_is_written_even_when_it_is_empty() -> None:
    written = write_canonical(
        "adminCreateBucketDoc", {"cmd": "create_bucket", "database": "app", "name": "User"}
    )
    assert "046669656c6473000500000000" in written.hex(), "fields is an empty array"


def test_the_writer_writes_an_array_of_documents_by_its_element_table() -> None:
    request: dict[str, Any] = {
        "cmd": "create_bucket",
        "database": "app",
        "name": "User",
        "fields": [{"name": "Age", "type": "int"}],
    }
    written = write_canonical("adminCreateBucketDoc", request)
    assert read_canonical("adminCreateBucketDoc", written, "request") == request
    request["fields"] = [{"name": "Age", "type": "int", "extra": 1}]
    with pytest.raises(InvalidArgumentError, match='"extra"'):
        write_canonical("adminCreateBucketDoc", request)


def test_list_and_count_refuse_a_name_that_is_not_1_to_1021_bytes_the_database_first() -> None:
    with pytest.raises(InvalidArgumentError, match="database"):
        encode_ring_list(RingListRequest(database="", bucket=""))
    with pytest.raises(InvalidArgumentError, match="bucket"):
        encode_ring_list(RingListRequest(database="app", bucket="b" * 1022))
    with pytest.raises(InvalidArgumentError, match="bucket"):
        encode_ring_count(RingCountRequest(database="app", bucket=""))
    encode_ring_count(RingCountRequest(database="d" * 1021, bucket="b" * 1021))


def test_list_refuses_fields_that_are_empty_repeated_too_many_too_long_or_not_text() -> None:
    def fields(names: list[str]) -> RingListRequest:
        return RingListRequest(database="app", bucket="User", fields=names)

    with pytest.raises(InvalidArgumentError, match="fields is empty"):
        encode_ring_list(fields([]))
    with pytest.raises(InvalidArgumentError, match='"A" twice'):
        encode_ring_list(fields(["A", "A"]))
    with pytest.raises(InvalidArgumentError, match="65 names"):
        encode_ring_list(fields([f"f{index}" for index in range(65)]))
    with pytest.raises(InvalidArgumentError, match="1 to 255"):
        encode_ring_list(fields([""]))
    with pytest.raises(InvalidArgumentError, match="1 to 255"):
        encode_ring_list(fields(["x" * 256]))
    encode_ring_list(fields([f"f{index}" for index in range(64)]))


def test_list_refuses_a_cursor_or_an_epoch_out_of_range() -> None:
    with pytest.raises(InvalidArgumentError, match="cursor"):
        encode_ring_list(RingListRequest(database="app", bucket="User", cursor=bytes(2060)))
    encode_ring_list(RingListRequest(database="app", bucket="User", cursor=bytes(2059)))
    with pytest.raises(InvalidArgumentError, match="epoch"):
        encode_ring_list(RingListRequest(database="app", bucket="User", epoch=-1))


def test_list_refuses_a_filter_that_is_not_one_bson_document() -> None:
    for bad in (bytes([1, 2, 3]), bytes.fromhex("0500000001")):
        with pytest.raises(InvalidArgumentError, match="filter"):
            encode_ring_list(RingListRequest(database="app", bucket="User", filter=bad))
    encode_ring_list(
        RingListRequest(database="app", bucket="User", filter=bytes.fromhex("0500000000"))
    )
