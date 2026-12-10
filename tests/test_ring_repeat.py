# SPDX-License-Identifier: Apache-2.0
"""K3a: the parts of the retry rule that need no network. Which keyed requests may be sent again
until the caller's deadline and which once; which refusals pass by themselves; how long to wait;
which admin commands repeat; and how the words of write_outcome fold across the attempts of one
request id. Ported from the Node tests of the same rules, which were ported from the Go driver's,
and held to the wire's own tables so a class, an operator or a command added to the wire without a
decision here fails."""

from __future__ import annotations

import sys
from typing import Any, Literal

from hoarddb.errors import HoardDBError
from hoarddb.ring._constants import UPDATE_OPERATOR, VERB, WORDS, WRITE_CLASS
from hoarddb.ring._errors import RingError, ring_error_of
from hoarddb.ring._keyed import RingFieldEntry, RingKeyedRequest, RingRead, RingWrite
from hoarddb.ring._outcome import (
    OutcomeTrail,
    UnknownOutcomeError,
    declared_unknown_outcome,
    fold_admin_trail,
    fold_trail,
    outcome_rank,
    settle_write_unavailable,
    write_outcome_of,
)
from hoarddb.ring._primitives import Prologue
from hoarddb.ring._repeat import (
    RETRY_BACKOFF_BASE_MS,
    RETRY_BACKOFF_MAX_MS,
    RepeatKind,
    admin_repeats,
    admin_writes,
    backoff_delay_ms,
    keyed_repeat_kind,
    passes_by_itself,
    passing_refusal,
    write_repeat_kind,
)

Word = Literal["not_applied", "applied", "unknown"]
TARGET: dict[str, Any] = {"bucket_id": 1, "decl_version": 1, "schema_seen": 1, "encoded_id": b""}
NO_PROLOGUE = Prologue(epoch=0, state_seq=0, deadline_ms=0)


def write(klass: int, fields: list[RingFieldEntry] | None = None) -> RingWrite:
    return RingWrite(klass=klass, fields=fields, **TARGET)


def verbs(*codes: int) -> RingWrite:
    return write(
        WRITE_CLASS["OpStoreVerb"], [RingFieldEntry(field_id=1, verb=code) for code in codes]
    )


def updates(*codes: int) -> RingWrite:
    return write(
        WRITE_CLASS["OpUpdate"], [RingFieldEntry(field_id=2, update_op=code) for code in codes]
    )


def refusal(code: int, word: Word | None = None) -> RingError:
    return ring_error_of(message="m", ring_code=code, operation="insert", write_outcome=word)


def wrapped(cause: BaseException, text: str = "insert into app.users") -> Exception:
    outer = Exception(text)
    outer.__cause__ = cause
    return outer


NO_QUORUM = 22
LEASE_LAPSED = 24
DECL_UNAVAILABLE = 34
UNAVAILABLE = 6
STOPPING = 44
CONFLICT = 29
BUCKET_EXISTS = 35
OWNER_DOWN = 21
NOT_OWNER = 19
STALE_EPOCH = 20
NOT_FOUND = 1
INVALID_ARGUMENT = 4
SCHEMA_NOT_CURRENT = 32

UNTIL: RepeatKind = "until_deadline"
ONCE: RepeatKind = "once"


def test_every_write_class_verb_and_update_operator_has_a_repeat_kind() -> None:
    op = UPDATE_OPERATOR
    rows: list[tuple[str, RingWrite, RepeatKind]] = [
        ("insert", write(WRITE_CLASS["OpInsert"]), UNTIL),
        ("upsert", write(WRITE_CLASS["OpUpsert"]), UNTIL),
        ("delete", write(WRITE_CLASS["OpDelete"]), UNTIL),
        ("ack", write(WRITE_CLASS["OpAck"]), UNTIL),
        ("release", write(WRITE_CLASS["OpRelease"]), UNTIL),
        ("extend", write(WRITE_CLASS["OpExtend"]), UNTIL),
        ("claim", write(WRITE_CLASS["OpClaim"]), ONCE),
        ("store put", verbs(VERB["VerbPut"]), UNTIL),
        ("store push", verbs(VERB["VerbPush"]), ONCE),
        ("store pop", verbs(VERB["VerbPop"]), ONCE),
        ("store take", verbs(VERB["VerbTake"]), ONCE),
        ("store inc", verbs(VERB["VerbInc"]), ONCE),
        ("store push many", verbs(VERB["VerbPushMany"]), ONCE),
        ("store put many", verbs(VERB["VerbPutMany"]), ONCE),
        ("two store puts in one request", verbs(VERB["VerbPut"], VERB["VerbPut"]), ONCE),
        ("a store verb with no field", write(WRITE_CLASS["OpStoreVerb"], []), ONCE),
        ("update set", updates(op["UpdateSet"]), UNTIL),
        ("update unset", updates(op["UpdateUnset"]), UNTIL),
        ("update rename", updates(op["UpdateRenameTo"]), UNTIL),
        (
            "update set, unset and rename together",
            updates(op["UpdateSet"], op["UpdateUnset"], op["UpdateRenameTo"]),
            UNTIL,
        ),
        ("update inc", updates(op["UpdateInc"]), ONCE),
        ("update mul", updates(op["UpdateMul"]), ONCE),
        ("update push", updates(op["UpdatePush"]), ONCE),
        ("update add to set", updates(op["UpdateAddToSet"]), ONCE),
        ("update min", updates(op["UpdateMin"]), ONCE),
        ("update max", updates(op["UpdateMax"]), ONCE),
        ("update set beside an inc", updates(op["UpdateSet"], op["UpdateInc"]), ONCE),
        ("a class this driver does not know", write(0x7F), ONCE),
    ]
    for name, operation, want in rows:
        assert write_repeat_kind(operation) == want, name
        request = RingKeyedRequest(prologue=NO_PROLOGUE, write=operation)
        assert keyed_repeat_kind(request) == want, f"{name} as a keyed request"
    named = {operation.klass for _, operation, _ in rows}
    for klass in WRITE_CLASS.values():
        assert klass in named, f"class 0x{klass:x} is named in the table above"
    verbs_named = {
        field.verb
        for _, operation, _ in rows
        if operation.klass == WRITE_CLASS["OpStoreVerb"]
        for field in operation.fields or []
    }
    for verb in VERB.values():
        assert verb in verbs_named, f"store verb {verb} is named"
    operators_named = {
        field.update_op
        for _, operation, _ in rows
        if operation.klass == WRITE_CLASS["OpUpdate"]
        for field in operation.fields or []
    }
    for operator in UPDATE_OPERATOR.values():
        assert operator in operators_named, f"update operator {operator} is named"


def test_a_read_repeats_until_the_deadline_whatever_the_requests_write_half_holds() -> None:
    request = RingKeyedRequest(
        prologue=NO_PROLOGUE,
        read=RingRead(klass=0x81, **TARGET),
        write=write(WRITE_CLASS["OpClaim"]),
    )
    assert keyed_repeat_kind(request) == UNTIL


def test_only_no_quorum_lease_lapsed_decl_unavailable_and_unavailable_pass_by_themselves() -> None:
    for code in (NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE, UNAVAILABLE):
        assert passes_by_itself(refusal(code)), f"code {code}"
        assert passes_by_itself(wrapped(refusal(code))), f"a wrapped code {code}"
    stops = (OWNER_DOWN, NOT_OWNER, STALE_EPOCH, NOT_FOUND, INVALID_ARGUMENT, SCHEMA_NOT_CURRENT)
    for code in stops:
        assert not passes_by_itself(refusal(code)), f"code {code} goes back to the caller at once"
    assert not passes_by_itself(Exception("the connection ended"))
    assert not passes_by_itself(None)
    assert not passes_by_itself("not an error")


def test_unavailable_passes_for_a_deduped_write_or_when_nothing_was_written() -> None:
    assert passing_refusal(refusal(UNAVAILABLE), UNTIL), "a write the owner dedupes"
    assert passing_refusal(refusal(UNAVAILABLE), ONCE) is None, "no word: the interim rule"
    assert passing_refusal(refusal(UNAVAILABLE, "unknown"), ONCE) is None
    assert passing_refusal(refusal(UNAVAILABLE, "applied"), ONCE) is None
    assert passing_refusal(refusal(UNAVAILABLE, "not_applied"), ONCE), "nothing was written"
    for code in (NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE):
        assert passing_refusal(refusal(code), ONCE), f"code {code} is decided at admission"
    declared = UnknownOutcomeError(refusal(NO_QUORUM), bytes(16))
    assert passing_refusal(declared, UNTIL) is None, "a write declared unknown is never sent again"


def test_the_backoff_is_a_random_wait_below_a_limit_that_doubles_per_refusal_and_stops_at_5_s() -> (
    None
):
    assert RETRY_BACKOFF_BASE_MS == 100
    assert RETRY_BACKOFF_MAX_MS == 5000
    for failures in range(1, 11):
        limit = min(RETRY_BACKOFF_BASE_MS * 2 ** (failures - 1), RETRY_BACKOFF_MAX_MS)
        assert backoff_delay_ms(failures, lambda: 0.0) == 0, f"after {failures} refusals none"
        longest = backoff_delay_ms(failures, lambda: 1 - sys.float_info.epsilon)
        assert limit * 0.99 < longest < limit, f"after {failures} refusals the longest {longest}"
        for _ in range(200):
            wait = backoff_delay_ms(failures)
            assert 0 <= wait < limit, f"after {failures} refusals a wait of {wait}, want < {limit}"
    assert backoff_delay_ms(1, lambda: 0.5) == 50, "the source can be replaced: no timer needed"


def test_every_admin_command_has_a_repeat_decision_and_a_write_decision() -> None:
    repeats = [
        "create_database", "create_bucket", "describe_bucket", "show_buckets", "show_databases",
        "describe_database", "describe_node", "seeding_status", "upgrade_status", "show_users",
        "describe_user", "sync_database",
    ]  # fmt: skip
    once = [
        "alter_bucket", "alter_database", "drop_bucket", "join", "promote", "leave", "remove_node",
        "replace_node", "seeding_retry", "seeding_forget", "create_user", "alter_user",
        "drop_user", "grant_role", "revoke_role", "finalize",
    ]  # fmt: skip
    writes = [
        "create_database", "create_bucket", "alter_bucket", "alter_database", "drop_bucket", "join",
        "promote", "leave", "remove_node", "replace_node", "seeding_retry", "seeding_forget",
        "create_user", "alter_user", "drop_user", "grant_role", "revoke_role", "finalize",
    ]  # fmt: skip
    commands = list(WORDS["admin_command"].values())
    for command in commands:
        assert (command in repeats) != (command in once), f"{command}: no repeat decision (or two)"
        assert admin_repeats(command) == (command in repeats), f"admin_repeats({command})"
        assert admin_writes(command) == (command in writes), f"admin_writes({command})"
    assert len(repeats) + len(once) == len(commands), "the decisions name every command"
    assert admin_repeats("a_verb_added_later") is False
    assert admin_writes("a_verb_added_later") is False


# ---- the words of write_outcome across the attempts of one request id --------------------------

REQUEST_ID = bytes(range(1, 17))
REQUEST_ID_HEX = "0102030405060708090a0b0c0d0e0f10"


def test_the_words_rank_by_how_little_they_claim_and_no_word_or_an_unlisted_one_is_unknown() -> (
    None
):
    assert outcome_rank("not_applied") < outcome_rank("applied") < outcome_rank("unknown")
    assert outcome_rank(None) == outcome_rank("unknown")
    assert outcome_rank("maybe") == outcome_rank("unknown")


def test_a_trail_keeps_the_least_certain_word_and_only_an_answered_unavailable_adds_one() -> None:
    trail = OutcomeTrail()
    assert trail.word is None
    trail.note("not_applied")
    trail.note("applied")
    trail.note("not_applied")
    assert trail.word == "applied", "applied outranks a later not_applied"
    trail.note("unknown")
    trail.note("applied")
    assert trail.word == "unknown"
    silent = OutcomeTrail()
    silent.note_answered(refusal(UNAVAILABLE))
    assert silent.word == "unknown", "an UNAVAILABLE with no member is an older node: unknown"
    moved = OutcomeTrail()
    moved.note_answered(refusal(NOT_OWNER, "applied"))
    moved.note_answered(Exception("connection ended"))
    assert moved.word is None, "a moved frame and a lost connection add no word"


def test_a_write_that_ends_on_an_answered_unavailable_comes_back_by_the_word_of_all_attempts() -> (
    None
):
    def settle(*words: Word | None) -> BaseException:
        trail = OutcomeTrail()
        for word in words[:-1]:
            trail.note(word or "unknown")
        outcome = settle_write_unavailable(refusal(UNAVAILABLE, words[-1]), REQUEST_ID, trail)
        assert isinstance(outcome, BaseException)
        return outcome

    not_applied = settle("not_applied", "not_applied")
    assert not declared_unknown_outcome(not_applied)
    assert write_outcome_of(not_applied) == "not_applied", "the refusal as it came"
    applied = settle("not_applied", "applied")
    assert not declared_unknown_outcome(applied) and write_outcome_of(applied) == "applied"
    held_after_applied = settle("applied", "not_applied")
    assert not declared_unknown_outcome(held_after_applied)
    assert write_outcome_of(held_after_applied) == "applied", "a hold does not undo the first apply"
    for unknown in (
        settle("not_applied", "unknown"),
        settle("unknown"),
        settle(None),
        settle("applied", "unknown"),
    ):
        assert declared_unknown_outcome(unknown), "unknown on any attempt, or no word: unknown"
        assert write_outcome_of(unknown) == "unknown"
    already = UnknownOutcomeError(refusal(UNAVAILABLE), REQUEST_ID)
    assert settle_write_unavailable(already, REQUEST_ID, OutcomeTrail()) is already
    other = refusal(NO_QUORUM)
    assert settle_write_unavailable(other, REQUEST_ID, OutcomeTrail()) is other


def test_a_final_refusal_keeps_what_an_earlier_send_left_unknown_or_applied() -> None:
    def trail_of(*words: Word) -> OutcomeTrail:
        trail = OutcomeTrail()
        for word in words:
            trail.note(word)
        return trail

    quorum = refusal(NO_QUORUM)
    assert fold_trail(quorum, REQUEST_ID, OutcomeTrail()) is quorum, "nothing seen: unchanged"
    assert fold_trail(quorum, REQUEST_ID, trail_of("not_applied")) is quorum
    assert declared_unknown_outcome(fold_trail(quorum, REQUEST_ID, trail_of("unknown")))
    after_applied = fold_trail(quorum, REQUEST_ID, trail_of("applied"))
    assert not declared_unknown_outcome(after_applied)
    assert write_outcome_of(after_applied) == "applied", "a refusal after an applied attempt"
    dial = fold_trail(Exception("the dial failed"), REQUEST_ID, trail_of("applied"))
    assert declared_unknown_outcome(dial), "not a refusal after an applied attempt: unknown"
    declared = UnknownOutcomeError(quorum, REQUEST_ID)
    assert fold_trail(declared, REQUEST_ID, trail_of("applied")) is declared


def admin_trail(*words: Word) -> OutcomeTrail:
    trail = OutcomeTrail()
    for word in words:
        trail.note(word)
    return trail


def test_an_admin_create_folds_every_send_and_an_empty_trail_leaves_the_failure_alone() -> None:
    """Go's foldAdminTrail (D8, G5): the word of the last frame is not the create's, so a create
    whose earlier send said unknown or applied and whose last said not_applied is declared
    unknown. A trail that has seen no send, and one of not_applied alone, return the failure
    unchanged. The create loop notes each answered UNAVAILABLE in the trail before it folds, so a
    frame with no word is unknown there; the empty trail is the fold's own contract."""

    def fold(last: Word, *earlier: Word) -> BaseException:
        folded = fold_admin_trail(refusal(UNAVAILABLE, last), REQUEST_ID, admin_trail(*earlier))
        assert isinstance(folded, BaseException)
        return folded

    unseen = refusal(UNAVAILABLE)
    assert fold_admin_trail(unseen, REQUEST_ID, OutcomeTrail()) is unseen, (
        "an empty trail says nothing of any send: the failure is returned unchanged"
    )
    held = fold("not_applied", "not_applied")
    assert not declared_unknown_outcome(held)
    assert write_outcome_of(held) == "not_applied", "every send wrote nothing: the refusal itself"
    earlier_trails: tuple[tuple[Word, ...], ...] = (
        ("unknown",),
        ("applied",),
        ("not_applied", "unknown"),
    )
    for earlier in earlier_trails:
        assert declared_unknown_outcome(fold("not_applied", *earlier)), (
            f"a create whose sends said {earlier}, then not_applied, is unknown"
        )


def test_an_admin_create_folds_stopping_and_returns_a_decisive_refusal_as_it_came() -> None:
    """STOPPING is refused before the request is ordered, so it folds like UNAVAILABLE after an
    attempt that said unknown, and is unchanged when every send said not_applied. A refusal of any
    other code is sent before the server applies anything: it is the caller's, unchanged."""
    stopping = refusal(STOPPING)
    assert fold_admin_trail(stopping, REQUEST_ID, admin_trail("not_applied")) is stopping, (
        "every send wrote nothing"
    )
    assert declared_unknown_outcome(fold_admin_trail(stopping, REQUEST_ID, admin_trail("unknown")))
    for code in (CONFLICT, BUCKET_EXISTS, NO_QUORUM):
        decisive = refusal(code)
        assert fold_admin_trail(decisive, REQUEST_ID, admin_trail("unknown")) is decisive, (
            "a refusal that is not UNAVAILABLE or STOPPING is the caller's, as it came"
        )
    declared = UnknownOutcomeError(refusal(UNAVAILABLE), REQUEST_ID)
    assert fold_admin_trail(declared, REQUEST_ID, admin_trail("applied")) is declared


def test_an_admin_create_of_unknown_outcome_says_to_read_the_state_back() -> None:
    """The advice is Go's unknownAdminError word for word: an admin command takes no
    WithRequestID to retry under, and the command must not be called safe to repeat."""
    folded = fold_admin_trail(refusal(UNAVAILABLE, "unknown"), REQUEST_ID, admin_trail("unknown"))
    assert isinstance(folded, UnknownOutcomeError)
    assert folded.message.endswith("Read the cluster's state back before running it again"), (
        folded.message
    )
    assert "safe to repeat" not in folded.message, folded.message
    assert f"request id {REQUEST_ID_HEX}" in folded.message


def test_a_write_of_unknown_outcome_names_the_request_id_wraps_the_failure_and_says_unknown() -> (
    None
):
    cause = refusal(UNAVAILABLE)
    unknown = UnknownOutcomeError(cause, REQUEST_ID)
    assert isinstance(unknown, HoardDBError)
    assert unknown.__cause__ is cause
    assert unknown.write_outcome == "unknown"
    assert unknown.code == "UNAVAILABLE"
    assert unknown.request_id == REQUEST_ID_HEX
    assert f"request id {REQUEST_ID_HEX}" in unknown.message
    assert f"request_id='{REQUEST_ID_HEX}'" in unknown.message
    assert declared_unknown_outcome(wrapped(unknown, "outer")), "found through wrapping"
    assert declared_unknown_outcome(cause) is False
    assert declared_unknown_outcome(None) is False


def test_what_is_known_about_a_failed_write_is_the_word_of_the_refusal_or_the_declaration() -> None:
    assert write_outcome_of(refusal(UNAVAILABLE, "applied")) == "applied"
    assert write_outcome_of(refusal(UNAVAILABLE)) is None
    assert write_outcome_of(UnknownOutcomeError(refusal(NO_QUORUM), REQUEST_ID)) == "unknown"
    assert write_outcome_of(Exception("x")) is None
    assert write_outcome_of(wrapped(refusal(UNAVAILABLE, "not_applied"), "outer")) == "not_applied"
