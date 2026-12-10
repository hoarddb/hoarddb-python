# SPDX-License-Identifier: Apache-2.0
"""What is known about whether a write was applied, across every attempt of one request id. The
write_outcome word of an error frame describes the frame it came on, one attempt, not the request:
a retry whose first attempt applied can meet a hold and answer not_applied, so no single frame's
word is the request's. A call keeps the least certain word of all its attempts (unknown over
applied over not_applied; a frame with no member counts as unknown, because an older node says
nothing), and resends only under that one id.
"""

from __future__ import annotations

from hoarddb.errors import HoardDBError, WriteOutcome
from hoarddb.ring._error_frame import RingWriteOutcome
from hoarddb.ring._errors import RingError, refusal_of, with_write_outcome


def outcome_rank(word: str | None) -> int:
    """How little a word claims: not_applied 0, applied 1, and unknown, no word or a word this
    driver does not know 2."""
    if word == "not_applied":
        return 0
    if word == "applied":
        return 1
    return 2


class UnknownOutcomeError(HoardDBError):
    """The failure of a write that may have been applied, with the way to retry it safely. It wraps
    the failure that left the outcome unknown (``__cause__``), a refusal of the resend included,
    and its type is what tells a caller that no further send follows."""

    default_code = "UNAVAILABLE"

    def __init__(
        self, cause: BaseException, request_id: bytes, *, advice: str | None = None
    ) -> None:
        hex_id = request_id.hex()
        text = cause.message if isinstance(cause, HoardDBError) else str(cause)
        retry = advice or f"To retry it safely, pass request_id='{hex_id}'"
        super().__init__(
            f"{text}. The write was sent, so the server may or may not have applied it "
            f"(request id {hex_id}). {retry}",
            code=cause.code if isinstance(cause, HoardDBError) else "UNAVAILABLE",
            wire_code=cause.wire_code if isinstance(cause, HoardDBError) else None,
            operation=cause.operation if isinstance(cause, HoardDBError) else "write",
            request_id=hex_id,
            write_outcome="unknown",
        )
        self.__cause__ = cause


def declared_unknown_outcome(error: object) -> bool:
    """Whether ``error``, or a failure in its chain of causes, is a write already declared unknown.
    A request that was merely sent and not answered is a wider question, which the connection unit
    answers."""
    at: object = error
    for _ in range(16):
        if at is None:
            return False
        if isinstance(at, UnknownOutcomeError):
            return True
        at = at.__cause__ if isinstance(at, BaseException) else None
    return False


def write_outcome_of(error: object) -> WriteOutcome | None:
    """What is known about whether a failed write was applied: the word of the refusal, or
    ``unknown`` for a write this driver declared unknown. None when the outcome is not stated (an
    older server, a read, an admin command other than a create, a refusal whose code is its own
    contract, an error that is not a refusal), and None is never "not applied". It finds the
    answer through wrapping."""
    if declared_unknown_outcome(error):
        return "unknown"
    refusal = refusal_of(error)
    return refusal.write_outcome if refusal is not None else None


class OutcomeTrail:
    """The least certain word seen across the attempts of one request id. A new trail has seen
    none."""

    def __init__(self) -> None:
        self.word: RingWriteOutcome | None = None

    def note(self, word: RingWriteOutcome) -> None:
        """Adds one attempt's word."""
        if self.word is None or outcome_rank(word) > outcome_rank(self.word):
            self.word = word

    def note_answered(self, error: object) -> None:
        """Adds the word of ``error`` when it is the server's answered UNAVAILABLE of a write: an
        absent member is unknown."""
        refusal = _unavailable_refusal(error)
        if refusal is not None:
            self.note(refusal.write_outcome or "unknown")
            return
        # STOPPING is refused before the write is ordered: this attempt wrote nothing, by meaning.
        # It says nothing of an attempt before it, so it can only add not_applied to the trail.
        stopping = refusal_of(error)
        if stopping is not None and stopping.code == "STOPPING":
            self.note("not_applied")


def _unavailable_refusal(error: object) -> RingError | None:
    refusal = refusal_of(error)
    return refusal if refusal is not None and refusal.code == "UNAVAILABLE" else None


def settle_write_unavailable(error: object, request_id: bytes, trail: OutcomeTrail) -> object:
    """The failure a write hands back when its sends ended on the server's answered UNAVAILABLE,
    for a request sent under ``request_id``; ``trail`` holds the words of all its attempts,
    ``error``'s included.

    - not_applied on every attempt: nothing was written, so the refusal is returned as it came.
    - applied, or applied and not_applied: the write took its position, so the refusal is returned
      with the word applied and is not declared unknown.
    - unknown on any attempt, or no word (an older node): declared unknown.
    """
    if declared_unknown_outcome(error):
        return error
    refusal = _unavailable_refusal(error)
    if refusal is None:
        return error
    trail.note_answered(error)
    if trail.word in ("not_applied", "applied"):
        # A refusal that stated no word carries none: it is declared unknown, never settled to a
        # word it did not say.
        if refusal.write_outcome is None:
            return UnknownOutcomeError(_as_exception(error), request_id)
        return with_write_outcome(refusal, trail.word)
    return UnknownOutcomeError(_as_exception(error), request_id)


def fold_trail(error: object, request_id: bytes, trail: OutcomeTrail) -> object:
    """The final failure of a write whose attempts under one request id ended on something other
    than an answered UNAVAILABLE (NO_QUORUM, LEASE_LAPSED, NOT_OWNER, a failed dial): an earlier
    attempt that left the outcome unknown, or applied, must not be dropped because the last attempt
    was refused or never sent. A write that said unknown, or an error that is not a refusal after
    an applied attempt, is declared unknown; a refusal after an applied attempt carries the word
    applied; with nothing or only not_applied seen, ``error`` is returned unchanged."""
    if trail.word in (None, "not_applied") or declared_unknown_outcome(error):
        return error
    refusal = refusal_of(error)
    if trail.word == "applied" and refusal is not None:
        return with_write_outcome(refusal, "applied")
    return UnknownOutcomeError(_as_exception(error), request_id)


def _as_exception(error: object) -> BaseException:
    return error if isinstance(error, BaseException) else RuntimeError(str(error))


def fold_admin_trail(error: object, request_id: bytes, trail: OutcomeTrail) -> object:
    """The final failure of a create whose sends ended on ``error``, given the words its earlier
    sends left in ``trail`` (Go's ``foldAdminTrail``).

    A create is several writes, so only a word of not_applied on every send says nothing was
    written: with nothing or only not_applied seen, or a failure already declared unknown, the
    failure is returned as it came. A coded refusal other than UNAVAILABLE or STOPPING is sent
    before the server applies anything, so it is the caller's too. The two ends that do not say
    whether a step ran -- the answered UNAVAILABLE and STOPPING -- are declared unknown, with the
    advice Go gives: an admin command takes no request id to retry under."""
    if trail.word in (None, "not_applied") or declared_unknown_outcome(error):
        return error
    refusal = refusal_of(error)
    if refusal is not None and refusal.code not in ("UNAVAILABLE", "STOPPING"):
        return error
    return UnknownOutcomeError(
        _as_exception(error),
        request_id,
        advice="Read the cluster's state back before running it again",
    )
