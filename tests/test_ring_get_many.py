# SPDX-License-Identifier: Apache-2.0
"""RING_GET_MANY: one client prologue, a count byte (1 to 255), then each key as a 2-byte length and
the body of a RING_KEYED get (0x81) or get_fields (0x89) read; the reply is a RING_REPLY with an
outcome and one answer per key. The frozen rows are the reference: every request this driver writes
is the row's bytes, every request the server refused is refused here from its bytes in the server's
own words, and every reply decodes to the answers its keys came to."""

from __future__ import annotations

import dataclasses
import re
from typing import Any

import pytest

import ringvec
import vectors
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._error_frame import decode_ring_error_frame
from hoarddb.ring._get_many import (
    GetManyError,
    GetManyFound,
    GetManyNotFound,
    RingGetManyRequest,
    check_ring_get_many_size,
    decode_ring_get_many,
    decode_ring_get_many_reply,
    encode_ring_get_many,
)
from hoarddb.ring._keyed import RingRead
from hoarddb.ring._primitives import Prologue
from ringkeyedrows import options_of, read_of

ROWS = [
    row for row in vectors.driver_vectors(group="ring") if row["name"].startswith("ring get-many")
]
ANSWERED_OK = [
    row for row in ROWS if row["kind"] == "exchange" and row["response"]["opcode"] == 223
]
ANSWERED_ERROR = [
    row for row in ROWS if row["kind"] == "exchange" and row["response"]["opcode"] == 162
]
REFUSED_ROWS = [row for row in ROWS if row["kind"] == "refuse"]

INPUTS = ringvec.load_ring_inputs()
INPUT_ROWS = [row for row in INPUTS["rows"] if row["opcode"] == 225]


def request_of(form: dict[str, Any]) -> RingGetManyRequest:
    prologue = Prologue(
        epoch=form["prologue"]["epoch"],
        state_seq=form["prologue"]["state_seq"],
        deadline_ms=form["prologue"]["deadline_ms"],
    )
    return RingGetManyRequest(prologue, [read_of(read) for read in form["reads"]])


def named(name: str) -> dict[str, Any]:
    return next(row for row in ROWS if row["name"] == name)


def payload_of(row: dict[str, Any]) -> bytes:
    return bytes.fromhex(row["request"]["payload_hex"])


def first_key() -> RingRead:
    return request_of(INPUT_ROWS[0]["input"]).reads[0]


def test_the_get_many_rows_of_the_corpus_are_there_to_be_replayed() -> None:
    assert len(ANSWERED_OK) == 6
    assert len(ANSWERED_ERROR) == 5
    assert len(REFUSED_ROWS) == 5
    assert len(INPUT_ROWS) == 6, "a structured input beside each request that is answered"


# ---- the request -------------------------------------------------------------------------------


def test_every_get_many_input_row_writes_its_payload_hex_reads_back_and_writes_it_again() -> None:
    for row in INPUT_ROWS:
        assert encode_ring_get_many(request_of(row["input"])).hex() == row["payload_hex"], row[
            "row"
        ]
        read = decode_ring_get_many(bytes.fromhex(row["payload_hex"]))
        assert encode_ring_get_many(read).hex() == row["payload_hex"], f"{row['row']}: written back"


def test_a_frame_holds_1_to_255_keys_and_a_256th_key_is_refused_before_anything_is_sent() -> None:
    key = first_key()
    prologue = Prologue(0, 0, 0)
    full = encode_ring_get_many(RingGetManyRequest(prologue, [key] * 255))
    assert len(decode_ring_get_many(full).reads) == 255
    with pytest.raises(
        InvalidArgumentError,
        match=r"at most 255 keys go in one get-many frame and this has 256\. Split it into "
        r"frames of 255 or fewer.*Nothing was sent",
    ):
        encode_ring_get_many(RingGetManyRequest(prologue, [key] * 256))
    with pytest.raises(
        InvalidArgumentError, match=r"carries 0 keys\. Send 1 to 255 keys, or use Get for one"
    ):
        encode_ring_get_many(RingGetManyRequest(prologue, []))
    check_ring_get_many_size(255)
    for count in (256, 0):
        with pytest.raises(InvalidArgumentError):
            check_ring_get_many_size(count)


def refuse(reads: list[RingRead], pattern: str) -> None:
    request = RingGetManyRequest(Prologue(4, 9, 5000), reads)
    with pytest.raises(InvalidArgumentError, match=pattern):
        encode_ring_get_many(request)


def test_a_key_that_is_no_get_or_asks_for_expand_is_refused_naming_the_key() -> None:
    key = first_key()
    refuse(
        [key, dataclasses.replace(key, klass=0x83, field_id=3, limit=10)],
        r"^key 1 of 2 is a store list \(class 0x83\)\. A get-many reads whole documents "
        r"\(get 0x81, get_fields 0x89\); read a store with a store list",
    )
    refuse(
        [dataclasses.replace(key, klass=0x02)],
        r"^key 0 of 1 is an update \(class 0x02\)\. A get-many reads documents only; send "
        r"writes in a RING_BATCH",
    )
    refuse(
        [dataclasses.replace(key, klass=0x7F)],
        r"^key 0 of 1 is class 0x7f, which is neither a write",
    )
    refuse(
        [dataclasses.replace(key, options=options_of({"expand": [{"field": "Author"}]}))],
        r"^key 0 of 1 asks for expand\. A get-many does not expand",
    )
    refuse(
        [key, dataclasses.replace(key, encoded_id=b"")],
        r"^key 1 of 2: document id encoding is 0 bytes",
    )


def test_the_corpus_intent_of_an_expand_on_a_key_says_the_same_words() -> None:
    intent = next(
        row for row in INPUTS["intents"] if row["row"] == "ring get-many refused: expand on a key"
    )
    first_sentence = intent["refused"]["message"].split(". ")[0]
    refuse(request_of(intent["intent"]).reads, "^" + re.escape(first_sentence))


# ---- the requests the server refuses -----------------------------------------------------------


def test_the_five_frames_the_server_refused_whole_are_refused_here_from_their_bytes() -> None:
    for row in ANSWERED_ERROR:
        message: str = row["response"]["payload_json"]["message"]
        # The server's text of a class refusal names the Go call that sends the right thing; the
        # sentence that names the key and its class is the same, and the byte-level refusals are
        # word for word.
        first = message.split(". ")[0]
        with pytest.raises(ProtocolError) as refusal:
            decode_ring_get_many(payload_of(row))
        assert refusal.value.message.startswith(first), row["name"]
        assert "class 0x" in message or refusal.value.message == message, row["name"]
        frame = decode_ring_error_frame(bytes.fromhex(row["response"]["payload_hex"]))
        assert frame.code == 4, f"{row['name']}: INVALID_ARGUMENT"
        assert frame.message == message, row["name"]


def test_the_five_refused_request_rows_are_refused_from_their_bytes() -> None:
    for row in REFUSED_ROWS:
        assert row["refuse"]["direction"] == "request"
        with pytest.raises(ProtocolError):
            decode_ring_get_many(payload_of(row))


def test_a_request_is_refused_for_each_way_it_can_be_cut_padded_or_lie_about_its_lengths() -> None:
    good = payload_of(named("ring get-many: every key found, in request order"))

    def refused(payload: bytes, pattern: str) -> None:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_get_many(payload)

    refused(
        good[:20],
        "starts with a 20-byte client prologue and a 1-byte count of keys, and this one is "
        "20 bytes",
    )
    refused(good[:25], "key 0 of 2 claims 47 bytes and 2 remain")
    refused(good + b"\x00", "1 bytes follow the last key")
    refused(good[:23], "key 0 of 2 claims 47 bytes and 0 remain")
    refused(good[:22], "key 0 of 2 is missing")
    refused(good[:20] + b"\x03" + good[21:], "key 2 of 3 is missing")
    refused(good[:22] + b"\x01" + good[23:], "key 0 of 2: ")


# ---- the replies -------------------------------------------------------------------------------


def answers_of(name: str, keys: int) -> list[Any]:
    return decode_ring_get_many_reply(bytes.fromhex(named(name)["response"]["payload_hex"]), keys)


def test_every_key_found_comes_back_as_its_document_in_request_order() -> None:
    ada, grace = answers_of("ring get-many: every key found, in request order", 2)
    assert isinstance(ada, GetManyFound) and isinstance(grace, GetManyFound)
    assert b"Ada" in ada.document
    assert b"grace" in grace.document


def test_a_miss_is_an_answer_and_not_an_error_and_a_get_fields_answers_its_fields() -> None:
    answers = answers_of("ring get-many: two buckets, a miss and a get_fields", 5)
    kinds = [
        "found"
        if isinstance(answer, GetManyFound)
        else "missing"
        if isinstance(answer, GetManyNotFound)
        else "error"
        for answer in answers
    ]
    assert kinds == ["found", "found", "missing", "found", "found"]


def test_a_key_answered_from_a_ready_copy_says_so() -> None:
    (only,) = answers_of("ring get-many: a key answered from a ready copy says so", 1)
    assert isinstance(only, GetManyFound) and only.served_from == "local"


def test_a_refused_key_over_budget_or_past_the_deadline_is_an_error_of_its_key() -> None:
    def code_of(name: str, keys: int, at: int) -> int:
        answer = answers_of(name, keys)[at]
        assert isinstance(answer, GetManyError), f"{name}: key {at} is an error"
        return answer.error.code

    assert code_of("ring get-many: one key refused, the others answered", 3, 1) == 3
    assert code_of("ring get-many: a key over the reply budget", 3, 1) == 14
    assert code_of("ring get-many: the deadline leaves a key not read", 3, 2) == 6
    others = answers_of("ring get-many: one key refused, the others answered", 3)
    assert isinstance(others[0], GetManyFound) and isinstance(others[2], GetManyFound)


def test_a_reply_that_is_no_batch_or_has_the_wrong_answer_count_or_a_bad_found_is_refused() -> None:
    reply = bytes.fromhex(
        named("ring get-many: every key found, in request order")["response"]["payload_hex"]
    )
    with pytest.raises(ProtocolError, match="answered a get-many of 3 keys with 2 answers"):
        decode_ring_get_many_reply(reply, 3)
    lone = bytes.fromhex("0d00000008666f756e64000000")
    with pytest.raises(ProtocolError, match="carries no answers"):
        decode_ring_get_many_reply(lone, 1)
    empty = write_canonical("RingReplyDoc", {"found": True})
    found = write_canonical("RingReplyDoc", {"outcome": "ok", "answers": [{"reply": empty}]})
    with pytest.raises(ProtocolError, match="found with 0 documents, want 1"):
        decode_ring_get_many_reply(found, 1)


def test_a_malformed_answer_refuses_the_whole_reply_and_does_not_spare_the_others() -> None:
    good = write_canonical("RingReplyDoc", {"found": True, "elements": [b"\x05\x00\x00\x00\x00"]})
    cut = good[:-2]
    reply = write_canonical(
        "RingReplyDoc", {"outcome": "ok", "answers": [{"reply": good}, {"reply": cut}]}
    )
    with pytest.raises(ProtocolError, match="answer 1"):
        decode_ring_get_many_reply(reply, 2)
