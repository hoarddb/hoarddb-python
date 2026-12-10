# SPDX-License-Identifier: Apache-2.0
"""The two rules of a store verb argument that unit 3 left out: the argument must be the canonical
layout of the document it holds (it re-encodes to the same bytes), and a push many or put many
carries 1 to 1000 elements. Both are decided by the writer before a byte is sent and by the reader
on the bytes of a request, and the frozen corpus row of a push many with 1001 elements is the
reference."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest

import rawbson
import vectors
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._keyed import (
    RingFieldEntry,
    RingKeyedRequest,
    RingWrite,
    decode_ring_keyed,
    encode_ring_keyed,
)
from hoarddb.ring._primitives import Prologue

PROLOGUE = Prologue(epoch=4, state_seq=9, deadline_ms=5000)
ENCODED_ID = bytes.fromhex("506164610000")


def verb_request(verb: int, arg: bytes) -> RingKeyedRequest:
    write = RingWrite(
        bucket_id=2254663609795936277,
        decl_version=1,
        schema_seen=1,
        encoded_id=ENCODED_ID,
        klass=5,
        fields=[RingFieldEntry(field_id=4, verb=verb, value=arg)],
    )
    return RingKeyedRequest(prologue=PROLOGUE, write=write)


def array_of(count: int, key: Callable[[int], str] = str) -> bytes:
    """An array of ``count`` int32 elements, named by ``key`` (the position by default)."""
    return rawbson.document(
        *(
            rawbson.element(0x10, key(position), rawbson.int32(position))
            for position in range(count)
        )
    )


def arg_with(name: str, value: bytes) -> bytes:
    return rawbson.document(rawbson.element(0x04, name, value))


def refused_by_writer(request: RingKeyedRequest, pattern: str) -> None:
    with pytest.raises(InvalidArgumentError, match=pattern):
        encode_ring_keyed(request)


# ---- the canonical re-encode -------------------------------------------------------------------


def test_an_argument_whose_array_keys_are_not_0_1_2_in_order_is_refused() -> None:
    skipped = arg_with("vs", array_of(2, lambda position: str(position * 2)))
    refused_by_writer(verb_request(6, skipped), "not one canonical BSON document")
    repeated = arg_with("vs", array_of(2, lambda _: "0"))
    refused_by_writer(verb_request(6, repeated), "not one canonical BSON document")
    nested = rawbson.document(rawbson.element(0x03, "a", arg_with("b", array_of(1, lambda _: "7"))))
    refused_by_writer(verb_request(1, nested), "not one canonical BSON document")


def test_the_refusal_says_how_to_name_the_elements() -> None:
    skipped = arg_with("vs", array_of(2, lambda position: str(position * 2)))
    refused_by_writer(
        verb_request(6, skipped), "Send arrays whose elements are named 0, 1, 2 in order"
    )


def test_a_boolean_written_as_any_byte_but_0_or_1_is_not_a_valid_document() -> None:
    arg = rawbson.document(rawbson.element(0x08, "r", b"\x02"))
    refused_by_writer(verb_request(1, arg), "not a valid BSON document: .*boolean")


def test_the_reader_refuses_an_argument_that_is_not_canonical_from_the_bytes_of_a_request() -> None:
    good = encode_ring_keyed(verb_request(6, arg_with("vs", array_of(1))))
    at = good.index(b"\x10\x30\x00")
    bad = good[: at + 1] + b"\x35" + good[at + 2 :]
    with pytest.raises(ProtocolError, match="not one canonical BSON document"):
        decode_ring_keyed(bad)
    assert decode_ring_keyed(good).write is not None, "the same bytes with the right key"


def test_canonical_arguments_of_every_shape_a_verb_sends_are_taken() -> None:
    for arg in (
        rawbson.document(rawbson.element(0x05, "v", rawbson.int32(1) + b"\x00\x07")),
        arg_with("vs", array_of(3)),
        rawbson.document(rawbson.element(0x08, "r", b"\x01")),
    ):
        encode_ring_keyed(verb_request(1, arg))


# ---- the element count of a push many and a put many -------------------------------------------


def test_a_push_many_or_put_many_of_1001_elements_is_refused_saying_how_to_split() -> None:
    arg = arg_with("vs", array_of(1001))
    refused_by_writer(
        verb_request(6, arg),
        r"^push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, "
        r"and this one has 1001 elements in \d+ bytes\.",
    )
    refused_by_writer(
        verb_request(7, arg_with("kvs", array_of(1001))),
        r"^put many takes 1 to 1000 elements .* has 1001 elements",
    )
    refused_by_writer(
        verb_request(6, arg),
        "Split the elements into calls of at most 1000 elements and 1 MiB each",
    )


def test_1000_elements_are_taken_and_none_is_refused_whether_the_list_is_empty_or_null() -> None:
    encode_ring_keyed(verb_request(6, arg_with("vs", array_of(1000))))
    encode_ring_keyed(verb_request(7, arg_with("kvs", array_of(1))))
    refused_by_writer(
        verb_request(6, arg_with("vs", array_of(0))),
        "push many takes 1 to 1000 elements and this one has none",
    )
    refused_by_writer(
        verb_request(7, rawbson.document(rawbson.element(0x0A, "kvs", b""))),
        "put many takes 1 to 1000 elements and this one has none",
    )


def test_the_count_is_the_edge_rule_and_a_single_push_is_not_counted() -> None:
    # A member that is no list, two members, and a push of one element naming a long list are
    # the owner's to refuse, not the edge's.
    encode_ring_keyed(
        verb_request(6, rawbson.document(rawbson.element(0x10, "vs", rawbson.int32(5))))
    )
    encode_ring_keyed(
        verb_request(
            6,
            rawbson.document(
                rawbson.element(0x04, "vs", array_of(2000)),
                rawbson.element(0x10, "x", rawbson.int32(1)),
            ),
        )
    )
    encode_ring_keyed(verb_request(1, arg_with("vs", array_of(2000))))


# ---- the frozen row ----------------------------------------------------------------------------


def test_the_corpus_row_of_a_push_many_with_1001_elements_is_refused_in_the_servers_words() -> None:
    name = "ring store: push many refused, more than 1000 elements"
    row = next(row for row in vectors.driver_vectors("exchange", "ring") if row["name"] == name)
    message: str = row["response"]["payload_json"]["message"]
    first = message.split(". Nothing was written")[0]
    assert re.match(r"^push many takes 1 to 1000 elements .* 1001 elements in 14920 bytes$", first)
    with pytest.raises(ProtocolError) as refusal:
        decode_ring_keyed(bytes.fromhex(row["request"]["payload_hex"]))
    assert first in refusal.value.message
