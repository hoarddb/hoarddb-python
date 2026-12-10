# SPDX-License-Identifier: Apache-2.0
"""Which requests may be sent again, after which refusals, and how long to wait: the parts of the
retry rule that need no network. A request is sent again under the one request id it was first
sent with, so the owner answers a repeat from its dedupe entry; the table below says which writes
that holds for. The rule is the Go driver's, written out again, and the tests hold it to the wire's
own lists of classes, verbs, update operators and admin commands.
"""

from __future__ import annotations

import random as _random
from collections.abc import Callable
from typing import Final, Literal

from hoarddb.ring._constants import UPDATE_OPERATOR, VERB, WORDS, WRITE_CLASS
from hoarddb.ring._errors import RingError, refusal_of
from hoarddb.ring._keyed import RingKeyedRequest, RingWrite
from hoarddb.ring._outcome import declared_unknown_outcome

# How a request may be sent again after a refusal that passes by itself. ``until_deadline``: a
# read, or a write that applies to the same effect or answers that it already landed when sent
# twice, so it repeats for as long as the caller waits. ``once``: a write that applies again when
# sent twice outside the owner's dedupe window (an increment, a push, a pop, a take, a claim), so it
# is sent again only where the server has said nothing was written.
RepeatKind = Literal["until_deadline", "once"]

# The first wait after a refusal, and the most any wait reaches.
RETRY_BACKOFF_BASE_MS: Final = 100
RETRY_BACKOFF_MAX_MS: Final = 5000

_SAME_EFFECT_CLASSES: Final = (
    WRITE_CLASS["OpInsert"],
    WRITE_CLASS["OpUpsert"],
    WRITE_CLASS["OpDelete"],
    WRITE_CLASS["OpAck"],
    WRITE_CLASS["OpRelease"],
    WRITE_CLASS["OpExtend"],
)
_SAME_EFFECT_UPDATES: Final = (
    UPDATE_OPERATOR["UpdateSet"],
    UPDATE_OPERATOR["UpdateUnset"],
    UPDATE_OPERATOR["UpdateRenameTo"],
)


def write_repeat_kind(write: RingWrite) -> RepeatKind:
    """The repeat kind of one write. A class this driver does not know is never assumed safe to
    repeat."""
    fields = write.fields or []
    if write.klass in _SAME_EFFECT_CLASSES:
        return "until_deadline"
    if write.klass == WRITE_CLASS["OpStoreVerb"]:
        only_put = len(fields) == 1 and fields[0].verb == VERB["VerbPut"]
        return "until_deadline" if only_put else "once"
    if write.klass == WRITE_CLASS["OpUpdate"]:
        same = all((field.update_op or 0) in _SAME_EFFECT_UPDATES for field in fields)
        return "until_deadline" if same else "once"
    return "once"


def keyed_repeat_kind(request: RingKeyedRequest) -> RepeatKind:
    """The repeat kind of one keyed request: a read changes nothing."""
    if request.read is not None:
        return "until_deadline"
    return "once" if request.write is None else write_repeat_kind(request.write)


def passing_refusal(error: object, kind: RepeatKind) -> RingError | None:
    """``error`` as a refusal that a later send may not get, or None when it is not one. NO_QUORUM,
    LEASE_LAPSED, DECL_UNAVAILABLE and STOPPING (a node in a clean stop) are decided at admission,
    before the request takes effect, so a later send is safe for any request. UNAVAILABLE is not:
    the server also answers it for a write that is already applied or whose apply failed, so a
    later send is safe only for a
    request the owner dedupes (``until_deadline``), or when the frame says not_applied. A write
    already declared unknown is never sent again, and no other refusal passes by itself:
    OWNER_DOWN above all, which a driver must never paper over."""
    if declared_unknown_outcome(error):
        return None
    refusal = refusal_of(error)
    if refusal is None:
        return None
    if refusal.code in ("NO_QUORUM", "LEASE_LAPSED", "DECL_UNAVAILABLE", "STOPPING"):
        return refusal
    if refusal.code == "UNAVAILABLE" and (
        kind == "until_deadline" or refusal.write_outcome == "not_applied"
    ):
        return refusal
    return None


def passes_by_itself(error: object) -> bool:
    """Whether ``error`` is a refusal that a later send of a request that is safe to repeat (a
    read, or a deduped write) may not get."""
    return passing_refusal(error, "until_deadline") is not None


def backoff_delay_ms(failures: int, source: Callable[[], float] = _random.random) -> float:
    """The wait in milliseconds before the next send after ``failures`` refusals in a row: a random
    duration below a limit that starts at 100 ms, doubles per refusal and stops at 5 s. ``source``
    is a random source in [0, 1), replaceable so a test needs no timer."""
    limit = RETRY_BACKOFF_BASE_MS
    step = 1
    while step < failures and limit < RETRY_BACKOFF_MAX_MS:
        limit *= 2
        step += 1
    return source() * min(limit, RETRY_BACKOFF_MAX_MS)


_ADMIN: Final = WORDS["admin_command"]

_ADMIN_REPEATS: Final = frozenset(
    _ADMIN[name]
    for name in (
        "AdminCreateDatabase",
        "AdminCreateBucket",
        "AdminDescribeBucket",
        "AdminShowBuckets",
        "AdminShowDatabases",
        "AdminDescribeDatabase",
        "AdminDescribeNode",
        "AdminSeedingStatus",
        "AdminUpgradeStatus",
        "AdminShowUsers",
        "AdminDescribeUser",
        "AdminSyncDatabase",
    )
)

_ADMIN_WRITES: Final = frozenset(
    _ADMIN[name]
    for name in (
        "AdminCreateDatabase",
        "AdminCreateBucket",
        "AdminAlterDatabase",
        "AdminAlterBucket",
        "AdminDropBucket",
        "AdminJoin",
        "AdminPromote",
        "AdminLeave",
        "AdminRemoveNode",
        "AdminReplaceNode",
        "AdminSeedingRetry",
        "AdminSeedingForget",
        "AdminFinalize",
        "AdminCreateUser",
        "AdminAlterUser",
        "AdminDropUser",
        "AdminGrantRole",
        "AdminRevokeRole",
    )
)


def admin_repeats(command: str) -> bool:
    """Whether a RING_ADMIN command refused with a refusal that passes by itself is sent again
    under its one request id until the caller's deadline. Reads repeat, and so do the two creates:
    the server documents both as safe to repeat, and a create of a bucket that exists with the same
    declaration answers with the existing one. Everything else is sent once and the refusal is the
    caller's: alter_database could answer "already at N" after an unknown outcome and hide the
    first result, alter_bucket and drop_bucket wait until their idempotence is stated, the
    membership verbs change who the cluster is, the seeding verbs act on a node's pull state,
    finalize cannot be undone, and an account change carries a drop sequence that needs its own
    decision. A command this driver does not know is never assumed safe."""
    return command in _ADMIN_REPEATS


def admin_writes(command: str) -> bool:
    """Whether a RING_ADMIN command changes the cluster's state. An answered UNAVAILABLE that ends
    one of them is declared unknown: the server's own code says that answer does not report
    whether the change was applied. sync_database changes no state: it only waits for logs to
    reach disk."""
    return command in _ADMIN_WRITES
