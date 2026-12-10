# SPDX-License-Identifier: Apache-2.0
"""The answers a fake ring node gives a RING_BATCH frame, read from the frame itself: one applied
answer per operation, a refused answer at a place, or a whole-frame refusal. A batch reply carries
1 to 255 answers, one per operation of the frame, so an answer count that disagrees with the frame
fails the test. Node's ring-batch-answers helper, one for one."""

from __future__ import annotations

from typing import Any

from docscene import USER_FIELDS, Answer
from hoarddb._core import frame, opcodes
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._constants import CODES, LIMIT
from ringserver import RING_REPLY, FakeConnection

# The prologue of a RING_BATCH request: the batch's payload count byte comes right after it.
BATCH_PROLOGUE_BYTES = 20
BATCH = 224
MAX_BATCH_OPS = LIMIT["MaxBatchOps"]


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def batch_count_of(payload: bytes) -> int:
    """How many operations the frame carries: the count byte after the prologue."""
    return payload[BATCH_PROLOGUE_BYTES]


def applied_answer() -> dict[str, Any]:
    """One applied answer: what the operation would have answered alone."""
    return {"reply": write_canonical("RingReplyDoc", {"write_outcome": "applied"})}


def refused_answer(code: int, message: str, word: str | None = None) -> dict[str, Any]:
    """One refused answer, with the message a test reads back."""
    members: dict[str, Any] = {"code": code, "message": message}
    if word is not None:
        members["write_outcome"] = word
    return {"error": write_canonical("ringErrorDoc", members)}


def found_answer(elements: list[bytes], **extra: Any) -> dict[str, Any]:
    """One found answer carrying ``elements``, as a pop, a take or a claim answers."""
    return {
        "reply": write_canonical(
            "RingReplyDoc",
            {"write_outcome": "applied", "found": True, "elements": elements, **extra},
        )
    }


def batch_reply(answers: list[dict[str, Any]]) -> bytes:
    """A batch reply of these answers; the outcome is partial when any answer is a refusal."""
    outcome = "partial" if any("error" in answer for answer in answers) else "ok"
    return write_canonical("RingReplyDoc", {"outcome": outcome, "answers": answers})


def answering_batch(answers: list[dict[str, Any]]) -> Answer:
    """A node that answers a RING_BATCH frame with exactly ``answers``."""
    payload = batch_reply(answers)

    def answer(received: frame.Frame, on: FakeConnection) -> None:
        on.reply(RING_REPLY, received.request_id, payload)

    return answer


def applying_each() -> Answer:
    """A node that answers every operation of the frame it receives with one applied answer."""

    def answer(received: frame.Frame, on: FakeConnection) -> None:
        answers = [applied_answer() for _ in range(batch_count_of(received.payload))]
        on.reply(RING_REPLY, received.request_id, batch_reply(answers))

    return answer


def answering_at(place: int, answer: dict[str, Any]) -> Answer:
    """A node that answers the operation at ``place`` with ``answer`` and applies the rest."""

    def fetch(received: frame.Frame, on: FakeConnection) -> None:
        answers = [
            answer if position == place else applied_answer()
            for position in range(batch_count_of(received.payload))
        ]
        on.reply(RING_REPLY, received.request_id, batch_reply(answers))

    return fetch


def refusing_whole(code: str, message: str, word: str | None = None) -> Answer:
    """The refusal of a whole batch frame, with a write_outcome word when ``word`` is given."""
    members: dict[str, Any] = {"code": code_of(code), "message": message}
    if word is not None:
        members["write_outcome"] = word
    payload = write_canonical("ringErrorDoc", members)

    def answer(received: frame.Frame, on: FakeConnection) -> None:
        on.reply(opcodes.ERROR, received.request_id, payload)

    return answer


def describing_at(decl: int) -> Answer:
    """The describe answer of the scene's bucket with declaration version ``decl``."""
    payload = write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": "1f4a2c9b7de30015",
            "state": "active",
            "decl_version": decl,
            "schema_version_seen": 1,
            "fields": USER_FIELDS,
        },
    )

    def answer(received: frame.Frame, on: FakeConnection) -> None:
        on.reply(RING_REPLY, received.request_id, payload)

    return answer
