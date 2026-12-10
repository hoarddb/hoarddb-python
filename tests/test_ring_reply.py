# SPDX-License-Identifier: Apache-2.0
"""The reply decoder: every RING_REPLY of the corpus that answers a list, a count or a keyed
request must decode, and write back to the same bytes and to the payload_json the frozen row holds;
the members that go together are held to each other."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

import ejson
import rawbson
import vectors
from hoarddb._bson import deserialize
from hoarddb.errors import ProtocolError
from hoarddb.ring._canonical import TypedBytes, write_canonical
from hoarddb.ring._constants import DOCUMENTS
from hoarddb.ring._reply import RingPosition, RingReply, decode_ring_entries, decode_ring_reply

EXCHANGES = vectors.driver_vectors("exchange", "ring")
# The replies to a list, a count and a keyed request: the opcodes whose requests this driver writes.
REPLY_ROWS = [
    row
    for row in EXCHANGES
    if row["response"]["opcode"] == 223 and row["request"]["opcode"] in (218, 219, 220)
]


def document_of(reply: RingReply) -> bytes:
    """A reply as the document the wire writes: the inverse of the decoder, so a decoded reply can
    be held to its bytes."""
    elements: list[bytes] = []
    for member in dataclasses.fields(reply):
        value: Any = getattr(reply, member.name)
        if value is None:
            continue
        if isinstance(value, TypedBytes):
            elements.append(rawbson.element(value.type, member.name, value.data))
            continue
        if isinstance(value, RingPosition):
            value = f"{value.epoch}:{value.seq}"
        single = write_canonical("RingReplyDoc", {member.name: value})
        elements.append(single[4:-1])
    return rawbson.document(*elements)


def reply_named(name: str) -> RingReply:
    row = next(row for row in REPLY_ROWS if row["name"] == name)
    return decode_ring_reply(bytes.fromhex(row["response"]["payload_hex"]))


def test_the_reply_fields_run_in_the_order_of_the_table() -> None:
    assert [member.name for member in dataclasses.fields(RingReply)] == [
        member.name for member in DOCUMENTS["RingReplyDoc"].members
    ]


def test_the_reply_rows_of_lists_counts_and_keyed_requests_are_there_to_be_replayed() -> None:
    assert len(REPLY_ROWS) == 52, "the RING_REPLY answers to RING_LIST, RING_COUNT and RING_KEYED"


def test_every_reply_row_decodes_writes_back_to_its_hex_and_reads_as_its_json() -> None:
    for row in REPLY_ROWS:
        payload = bytes.fromhex(row["response"]["payload_hex"])
        written = document_of(decode_ring_reply(payload))
        assert written.hex() == row["response"]["payload_hex"], (
            f"{row['name']}: the decoded reply writes back"
        )
        assert deserialize(written) == ejson.to_python(row["response"]["payload_json"]), (
            f"{row['name']}: the decoded reply is the row's payload_json"
        )


def test_a_get_a_page_a_heap_peek_and_a_guard_that_did_not_hold_carry_what_a_caller_reads() -> None:
    get = reply_named("ring keyed: get one document")
    assert get.found is True
    assert get.elements is not None and len(get.elements) == 1
    assert get.epoch == 4
    assert get.state_seq == 9
    page = reply_named("ring keyed: a hashStore page carries the keys")
    assert page.keys == ["grace", "linus"]
    assert page.more is True
    assert page.cursor == b"linus"
    peek = reply_named("ring keyed: a heapStore peek carries entry ids and priorities")
    assert peek.priorities == [9, 5]
    refused = reply_named("ring update guard refused")
    assert refused.write_outcome == "not_applied"
    assert refused.reason == "guard"
    assert refused.document is not None and refused.position is None
    applied = next(
        reply
        for reply in (
            decode_ring_reply(bytes.fromhex(r["response"]["payload_hex"])) for r in REPLY_ROWS
        )
        if reply.position is not None
    )
    assert isinstance(applied.position, RingPosition)
    assert isinstance(applied.position.epoch, int)


def int64(name: str, value: int) -> bytes:
    return rawbson.element(0x12, name, value.to_bytes(8, "little", signed=True))


def boolean(name: str, value: bool) -> bytes:
    return rawbson.element(0x08, name, bytes([1 if value else 0]))


def binary(name: str, data: bytes) -> bytes:
    return rawbson.element(0x05, name, rawbson.int32(len(data)) + b"\x00" + data)


def array(name: str, kind: int, values: list[bytes]) -> bytes:
    return rawbson.element(
        0x04,
        name,
        rawbson.document(*(rawbson.element(kind, str(i), value) for i, value in enumerate(values))),
    )


def test_a_reply_refuses_what_a_reply_does_not_say() -> None:
    string = rawbson.string_element
    cases: list[tuple[bytes, str]] = [
        (rawbson.document(string("cmd", "show_buckets")), '"cmd".*another kind of body'),
        (
            rawbson.document(
                rawbson.element(0x10, "code", rawbson.int32(4)), string("message", "x")
            ),
            '"code" and "message".*another kind of body',
        ),
        (
            rawbson.document(
                string("served_by", "a"), string("future", "x"), string("future", "y")
            ),
            '"future" twice',
        ),
        (rawbson.document(string("write_outcome", "not_applied")), "carries no reason"),
        (
            rawbson.document(string("write_outcome", "applied"), string("reason", "guard")),
            "goes only with write_outcome not_applied",
        ),
        (rawbson.document(string("write_outcome", "maybe")), 'write_outcome "maybe" is not one of'),
        (rawbson.document(string("guard_field", "Status")), "no reason"),
        (rawbson.document(boolean("document_truncated", True)), "without deduped"),
        (
            rawbson.document(array("keys", 0x02, [rawbson.string("a")])),
            "keys has 1 entries and elements has 0",
        ),
        (rawbson.document(binary("lease", bytes(15))), "lease is 15 bytes"),
        (rawbson.document(int64("count", -1)), "count is -1"),
        (rawbson.document(string("position", "4:09")), "not epoch:seq in plain decimal"),
        (
            rawbson.document(string("position", "9223372036854775808:1")),
            "above the BSON int64 range",
        ),
        (rawbson.document(string("served_from", "both")), 'served_from is "both"'),
        (
            rawbson.document(rawbson.element(0x10, "scanned", rawbson.int32(1))),
            "scanned and skipped go together",
        ),
        (
            rawbson.document(
                binary("document", bytes.fromhex("0500000000")), string("served_by", "a")
            ),
            "out of order",
        ),
        (rawbson.document(binary("document", bytes.fromhex("0500000000"))), "no write_outcome"),
    ]
    for payload, pattern in cases:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_reply(payload)


def test_a_reply_of_no_members_is_a_reply_and_an_unknown_member_is_skipped() -> None:
    assert decode_ring_reply(rawbson.document()) == RingReply()
    skipped = rawbson.document(
        rawbson.string_element("served_by", "node-a"),
        rawbson.string_element("a_future_member", "x"),
    )
    assert decode_ring_reply(skipped) == RingReply(served_by="node-a")


def test_a_list_page_reads_as_its_records_and_a_damaged_one_is_refused_naming_the_record() -> None:
    page = reply_named("ring list: the first page of a bucket")
    assert page.entries is not None
    entries = decode_ring_entries(page.entries)
    assert len(entries) == 1
    assert entries[0].slot == 5737
    assert entries[0].encoded_id.hex() == "506164610000"
    blob = page.entries
    cases: list[tuple[bytes, str]] = [
        (blob[:-1], "left|cut"),
        (bytes([0x20, 0x00, 1, 0x50]), "slot 8192"),
        (bytes([0x00, 0x01, 0]), "id of 0 bytes"),
        (bytes([0x00, 0x01]), "cut off|uvarint"),
    ]
    for damaged, pattern in cases:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_entries(damaged)
    with pytest.raises(ProtocolError, match="entries are not a list page"):
        decode_ring_reply(rawbson.document(binary("entries", bytes([0x20, 0x00, 1, 0x50]))))
