# SPDX-License-Identifier: Apache-2.0
"""The outcome and answers of a RING_BATCH (and RING_GET_MANY) reply are read for their meaning, not
only their layout: the two go together, a batch holds 1 to 255 answers, each answer is exactly one
of a lone reply and an error, a batch does not nest, the outcome says whether any answer is an
error, and nothing of a lone reply sits beside them but the node's epoch and state sequence. Each
answer is read with the decoder of the lone reply or the error it is, so a bad one refuses the whole
reply."""

from __future__ import annotations

from typing import Any

import pytest

import vectors
from hoarddb.errors import ProtocolError
from hoarddb.ring import _reply
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._reply import decode_ring_reply

BATCH_ROWS = [
    row
    for row in vectors.driver_vectors("exchange", "ring")
    if row["request"]["opcode"] == 224 and row["response"]["opcode"] == 223
]

LONE_REPLY = write_canonical("RingReplyDoc", {"write_outcome": "applied", "copies_confirmed": 2})
ERROR_PAYLOAD = write_canonical(
    "ringErrorDoc", {"code": 4, "message": "a name is missing. Send one"}
)


def batch(**members: Any) -> bytes:
    return write_canonical("RingReplyDoc", members)


def refused(payload: bytes, pattern: str) -> None:
    with pytest.raises(ProtocolError, match=pattern):
        decode_ring_reply(payload)


def test_the_batch_reply_rows_of_the_corpus_decode_and_answer_as_their_outcome_says() -> None:
    assert len(BATCH_ROWS) == 7, "the RING_REPLY answers to a RING_BATCH"
    for row in BATCH_ROWS:
        reply = decode_ring_reply(bytes.fromhex(row["response"]["payload_hex"]))
        answers = _reply.decode_ring_answers(reply)
        assert len(answers) == len(reply.answers or []), row["name"]
        any_error = any(isinstance(answer, _reply.RingAnswerError) for answer in answers)
        assert reply.outcome == ("partial" if any_error else "ok"), row["name"]


def test_an_answer_is_read_as_a_lone_reply_or_as_the_error_frame_it_is() -> None:
    reply = decode_ring_reply(
        batch(outcome="partial", answers=[{"reply": LONE_REPLY}, {"error": ERROR_PAYLOAD}])
    )
    first, second = _reply.decode_ring_answers(reply)
    assert isinstance(first, _reply.RingAnswerReply)
    assert first.reply.write_outcome == "applied" and first.reply.copies_confirmed == 2
    assert isinstance(second, _reply.RingAnswerError)
    assert second.error.code == 4


def test_a_batch_with_every_answer_a_reply_is_ok_and_one_error_makes_it_partial() -> None:
    assert decode_ring_reply(batch(outcome="ok", answers=[{"reply": LONE_REPLY}])).outcome == "ok"
    partial = decode_ring_reply(batch(outcome="partial", answers=[{"error": ERROR_PAYLOAD}]))
    assert partial.outcome == "partial"
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}, {"error": ERROR_PAYLOAD}]),
        'has outcome "ok", want "partial"',
    )
    refused(
        batch(outcome="partial", answers=[{"reply": LONE_REPLY}]),
        'has outcome "partial", want "ok"',
    )
    refused(batch(outcome="done", answers=[{"reply": LONE_REPLY}]), 'outcome "done"')


def test_the_outcome_and_the_answers_go_together_and_a_batch_holds_1_to_255_answers() -> None:
    refused(batch(outcome="ok"), "carries 1 to 255 answers and this one has 0")
    refused(batch(answers=[{"reply": LONE_REPLY}]), "outcome")
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}] * 256),
        "1 to 255 answers and this one has 256",
    )
    decode_ring_reply(batch(outcome="ok", answers=[{"reply": LONE_REPLY}] * 255))


def test_an_answer_is_a_reply_or_an_error_and_never_both_or_neither() -> None:
    refused(
        batch(outcome="partial", answers=[{"reply": LONE_REPLY, "error": ERROR_PAYLOAD}]),
        "answer 0 .* a reply or an error, exactly one",
    )
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}, {}]),
        "answer 1 .* a reply or an error, exactly one",
    )


def test_a_batch_does_not_nest_and_a_bad_answer_refuses_the_whole_reply_naming_it() -> None:
    inner = batch(outcome="ok", answers=[{"reply": LONE_REPLY}])
    refused(batch(outcome="ok", answers=[{"reply": inner}]), "answer 0 .* a batch does not nest")
    not_a_document = b"\x01\x02\x03"
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}, {"reply": not_a_document}]), "answer 1"
    )
    refused(batch(outcome="partial", answers=[{"error": not_a_document}]), "answer 0")
    cut_short = write_canonical("ringErrorDoc", {"code": 4, "message": "x"})[:12]
    refused(batch(outcome="partial", answers=[{"error": cut_short}]), "answer 0")


def test_only_epoch_and_state_seq_may_sit_beside_the_outcome_and_the_answers() -> None:
    decode_ring_reply(batch(outcome="ok", answers=[{"reply": LONE_REPLY}], epoch=4, state_seq=9))
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}], found=True),
        "no member of a lone reply",
    )
    refused(
        batch(outcome="ok", answers=[{"reply": LONE_REPLY}], write_outcome="applied"),
        "no member of a lone reply",
    )
