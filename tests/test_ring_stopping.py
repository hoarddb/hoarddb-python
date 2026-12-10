# SPDX-License-Identifier: Apache-2.0
"""STOPPING (0x2C): a node in a clean stop refuses before it orders a write. The Go driver passes it
by itself for any request (repeat.go passingRefusal) and records not_applied on the trail of the
request id (outcome.go noteAnswered); the corpus gained the code after the first ring units of this
package merged."""

from __future__ import annotations

from hoarddb.errors import HoardDBError
from hoarddb.ring._errors import RingError, StoppingError, ring_error_of
from hoarddb.ring._outcome import OutcomeTrail
from hoarddb.ring._repeat import RepeatKind, passing_refusal

STOPPING = ring_error_of(message="stopping", ring_code=0x2C, operation="insert")


def test_stopping_is_its_own_class_and_a_refusal_a_later_send_may_not_get() -> None:
    assert isinstance(STOPPING, StoppingError)
    assert isinstance(STOPPING, RingError)
    assert STOPPING.code == "STOPPING"
    assert STOPPING.error_class == "unavailable"
    kinds: list[RepeatKind] = ["until_deadline", "once"]
    for kind in kinds:
        assert passing_refusal(STOPPING, kind) is STOPPING, kind


def test_stopping_adds_not_applied_to_the_trail_and_never_lowers_a_worse_word() -> None:
    fresh = OutcomeTrail()
    fresh.note_answered(STOPPING)
    assert fresh.word == "not_applied"
    unknown = OutcomeTrail()
    unknown.note("unknown")
    unknown.note_answered(STOPPING)
    assert unknown.word == "unknown"
    applied = OutcomeTrail()
    applied.note("applied")
    applied.note_answered(STOPPING)
    assert applied.word == "applied"


def test_another_refusal_leaves_the_trail_alone() -> None:
    other: HoardDBError = ring_error_of(message="no", ring_code=0x13, operation="insert")
    trail = OutcomeTrail()
    trail.note_answered(other)
    assert trail.word is None
