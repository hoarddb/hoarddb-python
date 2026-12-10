# SPDX-License-Identifier: Apache-2.0
"""What a refusal from a ring node is to a caller: one RingError with the wire code, the server's
text (which names the fix), the structured detail of the codes that define one, and for a keyed
write what the server said about whether it was applied. Each code the wire registers from 0x12 to
0x2C has a class of its own, so ``except`` can tell a caller to refresh and resend (NotOwnerError)
from one to stop (DocumentExistsRingError); the six codes older than that and CONFLICT map onto the
classes the driver already has (see below), and RESULT_TOO_LARGE is a RingError with its name in
``code``. A code this driver does not list is a RingError named UNKNOWN(n).

The mapping onto the existing hierarchy: every ring refusal is a :class:`RingError`, which is a
:class:`~hoarddb.errors.HoardDBError`. Where the driver already has a class for the code, the ring
class is also an instance of it (a ring NOT_FOUND is a NotFoundError, a ring DOCUMENT_EXISTS is a
DocumentExistsError), so code written against the existing classes keeps working; the ring class
adds ``ring_code``, ``detail`` and ``error_class``.
"""

from __future__ import annotations

from typing import Final, Literal

from hoarddb.errors import (
    ConflictError,
    DocumentExistsError,
    FieldTypeError,
    HoardDBError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    UnavailableError,
    WriteOutcome,
)
from hoarddb.ring._constants import CODES
from hoarddb.ring._error_frame import (
    RingErrorDetail,
    decode_ring_error_frame,
    ring_code_name,
)

# How a caller should treat a code. This is the driver's grouping and is not on the wire:
# ``moved`` and ``unavailable`` refusals pass by themselves, ``schema`` asks for the declaration
# again, and the rest are final.
RingErrorClass = Literal[
    "not_found",
    "exists",
    "permission",
    "invalid",
    "too_large",
    "unavailable",
    "moved",
    "schema",
    "conflict",
    "cluster",
    "corrupt",
]

# The class of every code the wire registers. A code added to the wire without a line here fails
# the tests.
RING_ERROR_CLASS: Final[dict[str, RingErrorClass]] = {
    "NOT_FOUND": "not_found",
    "PERMISSION_DENIED": "permission",
    "INVALID_ARGUMENT": "invalid",
    "UNAVAILABLE": "unavailable",
    "RESULT_TOO_LARGE": "too_large",
    "FIELD_TYPE": "invalid",
    "DOCUMENT_EXISTS": "exists",
    "NOT_OWNER": "moved",
    "STALE_EPOCH": "moved",
    "OWNER_DOWN": "unavailable",
    "NO_QUORUM": "unavailable",
    "RF_UNSUPPORTED": "invalid",
    "LEASE_LAPSED": "unavailable",
    "EPOCH_FENCED": "cluster",
    "SEQ_GAP": "cluster",
    "LOG_BELOW_HORIZON": "cluster",
    "STATE_MOVED": "conflict",
    "CONFLICT": "conflict",
    "CLUSTER_MISMATCH": "cluster",
    "NOT_A_DATA_NODE": "cluster",
    "SCHEMA_NOT_CURRENT": "schema",
    "BUCKET_DROPPING": "unavailable",
    "DECL_UNAVAILABLE": "unavailable",
    "BUCKET_EXISTS": "exists",
    "RESERVED_NAME": "invalid",
    "BUCKET_ID_COLLISION": "conflict",
    "SEED_NOT_HELD": "conflict",
    "REPLACE_TARGET_HAS_DATA": "conflict",
    "MINT_FAILED": "unavailable",
    "CORRUPT_KEY": "corrupt",
    "SEED_HELD": "conflict",
    "USER_EXISTS": "exists",
    "STOPPING": "unavailable",
}


class RingError(HoardDBError):
    """A refusal from a ring node. ``code`` is the wire's name for the number, ``ring_code`` the
    number itself, and ``detail`` the structured detail of the codes that define one."""

    default_code = "RING_ERROR"

    ring_code: int
    detail: RingErrorDetail | None

    def __init__(
        self,
        message: str,
        *,
        ring_code: int,
        detail: RingErrorDetail | None = None,
        operation: str = "",
        target: str | None = None,
        request_id: str | None = None,
        write_outcome: WriteOutcome | None = None,
    ) -> None:
        name = ring_code_name(ring_code)
        super().__init__(
            message,
            code=name if name is not None else f"UNKNOWN({ring_code})",
            wire_code=ring_code,
            operation=operation,
            target=target,
            request_id=request_id,
            write_outcome=write_outcome,
        )
        self.ring_code = ring_code
        self.detail = detail

    @property
    def error_class(self) -> RingErrorClass | None:
        """How a caller should treat this refusal, or None for a code this driver does not list."""
        return RING_ERROR_CLASS.get(self.code)


class RingNotFoundError(RingError, NotFoundError):
    """The ring's NOT_FOUND."""

    default_code = "NOT_FOUND"


class RingPermissionDeniedError(RingError, PermissionDeniedError):
    """The ring's PERMISSION_DENIED."""

    default_code = "PERMISSION_DENIED"


class RingInvalidArgumentError(RingError, InvalidArgumentError):
    """The ring's INVALID_ARGUMENT."""

    default_code = "INVALID_ARGUMENT"


class RingUnavailableError(RingError, UnavailableError):
    """The ring's UNAVAILABLE. ``write_outcome`` says whether a keyed write was applied."""

    default_code = "UNAVAILABLE"


class RingFieldTypeError(RingError, FieldTypeError):
    """The ring's FIELD_TYPE."""

    default_code = "FIELD_TYPE"


class DocumentExistsRingError(RingError, DocumentExistsError):
    """The ring's DOCUMENT_EXISTS (0x12): an insert named an id that already holds a document."""

    default_code = "DOCUMENT_EXISTS"


class RingConflictError(RingError, ConflictError):
    """The ring's CONFLICT."""

    default_code = "CONFLICT"


class NotOwnerError(RingError):
    """The ring's NOT_OWNER."""

    default_code = "NOT_OWNER"


class StaleEpochError(RingError):
    """The ring's STALE_EPOCH."""

    default_code = "STALE_EPOCH"


class OwnerDownError(RingError):
    """The ring's OWNER_DOWN."""

    default_code = "OWNER_DOWN"


class NoQuorumError(RingError):
    """The ring's NO_QUORUM."""

    default_code = "NO_QUORUM"


class RfUnsupportedError(RingError):
    """The ring's RF_UNSUPPORTED."""

    default_code = "RF_UNSUPPORTED"


class LeaseLapsedError(RingError):
    """The ring's LEASE_LAPSED."""

    default_code = "LEASE_LAPSED"


class EpochFencedError(RingError):
    """The ring's EPOCH_FENCED."""

    default_code = "EPOCH_FENCED"


class SeqGapError(RingError):
    """The ring's SEQ_GAP."""

    default_code = "SEQ_GAP"


class LogBelowHorizonError(RingError):
    """The ring's LOG_BELOW_HORIZON."""

    default_code = "LOG_BELOW_HORIZON"


class StateMovedError(RingError):
    """The ring's STATE_MOVED."""

    default_code = "STATE_MOVED"


class ClusterMismatchError(RingError):
    """The ring's CLUSTER_MISMATCH."""

    default_code = "CLUSTER_MISMATCH"


class NotADataNodeError(RingError):
    """The ring's NOT_A_DATA_NODE."""

    default_code = "NOT_A_DATA_NODE"


class SchemaNotCurrentError(RingError):
    """The ring's SCHEMA_NOT_CURRENT."""

    default_code = "SCHEMA_NOT_CURRENT"


class BucketDroppingError(RingError):
    """The ring's BUCKET_DROPPING."""

    default_code = "BUCKET_DROPPING"


class DeclUnavailableError(RingError):
    """The ring's DECL_UNAVAILABLE."""

    default_code = "DECL_UNAVAILABLE"


class BucketExistsError(RingError):
    """The ring's BUCKET_EXISTS."""

    default_code = "BUCKET_EXISTS"


class ReservedNameError(RingError):
    """The ring's RESERVED_NAME."""

    default_code = "RESERVED_NAME"


class BucketIdCollisionError(RingError):
    """The ring's BUCKET_ID_COLLISION."""

    default_code = "BUCKET_ID_COLLISION"


class SeedNotHeldError(RingError):
    """The ring's SEED_NOT_HELD."""

    default_code = "SEED_NOT_HELD"


class ReplaceTargetHasDataError(RingError):
    """The ring's REPLACE_TARGET_HAS_DATA."""

    default_code = "REPLACE_TARGET_HAS_DATA"


class MintFailedError(RingError):
    """The ring's MINT_FAILED."""

    default_code = "MINT_FAILED"


class CorruptKeyError(RingError):
    """The ring's CORRUPT_KEY."""

    default_code = "CORRUPT_KEY"


class SeedHeldError(RingError):
    """The ring's SEED_HELD."""

    default_code = "SEED_HELD"


class UserExistsError(RingError):
    """The ring's USER_EXISTS."""

    default_code = "USER_EXISTS"


class StoppingError(RingError):
    """The ring's STOPPING: a node in a clean stop refuses before it orders a write, so nothing was
    written by this attempt and a later send to another node may pass."""

    default_code = "STOPPING"


# The class of each code that has one of its own; DOCUMENT_EXISTS is picked in ring_error_of.
_CLASS_OF_CODE: Final[dict[str, type[RingError]]] = {
    "NOT_FOUND": RingNotFoundError,
    "PERMISSION_DENIED": RingPermissionDeniedError,
    "INVALID_ARGUMENT": RingInvalidArgumentError,
    "UNAVAILABLE": RingUnavailableError,
    "FIELD_TYPE": RingFieldTypeError,
    "DOCUMENT_EXISTS": DocumentExistsRingError,
    "CONFLICT": RingConflictError,
    "NOT_OWNER": NotOwnerError,
    "STALE_EPOCH": StaleEpochError,
    "OWNER_DOWN": OwnerDownError,
    "NO_QUORUM": NoQuorumError,
    "RF_UNSUPPORTED": RfUnsupportedError,
    "LEASE_LAPSED": LeaseLapsedError,
    "EPOCH_FENCED": EpochFencedError,
    "SEQ_GAP": SeqGapError,
    "LOG_BELOW_HORIZON": LogBelowHorizonError,
    "STATE_MOVED": StateMovedError,
    "CLUSTER_MISMATCH": ClusterMismatchError,
    "NOT_A_DATA_NODE": NotADataNodeError,
    "SCHEMA_NOT_CURRENT": SchemaNotCurrentError,
    "BUCKET_DROPPING": BucketDroppingError,
    "DECL_UNAVAILABLE": DeclUnavailableError,
    "BUCKET_EXISTS": BucketExistsError,
    "RESERVED_NAME": ReservedNameError,
    "BUCKET_ID_COLLISION": BucketIdCollisionError,
    "SEED_NOT_HELD": SeedNotHeldError,
    "REPLACE_TARGET_HAS_DATA": ReplaceTargetHasDataError,
    "MINT_FAILED": MintFailedError,
    "CORRUPT_KEY": CorruptKeyError,
    "SEED_HELD": SeedHeldError,
    "USER_EXISTS": UserExistsError,
    "STOPPING": StoppingError,
}

# The wire code of every class from 0x13 on, so a test can hold each to its number.
RING_CLASS_CODES: Final[tuple[str, ...]] = tuple(
    entry["name"] for entry in CODES if entry["value"] >= 0x13
)

# The registered code names, so a test can hold the table above to the wire.
REGISTERED_RING_CODES: Final[tuple[str, ...]] = tuple(entry["name"] for entry in CODES)


def ring_error_of(
    *,
    message: str,
    ring_code: int,
    operation: str,
    target: str | None = None,
    request_id: str | None = None,
    detail: RingErrorDetail | None = None,
    write_outcome: WriteOutcome | None = None,
) -> RingError:
    """The refusal for a code number: its class, or a RingError named by the code (UNKNOWN(n) when
    this driver does not list it)."""
    name = ring_code_name(ring_code)
    kind = _CLASS_OF_CODE.get(name or "", RingError)
    return kind(
        message,
        ring_code=ring_code,
        detail=detail,
        operation=operation,
        target=target,
        request_id=request_id,
        write_outcome=write_outcome,
    )


def ring_error_from_frame(
    payload: bytes,
    *,
    operation: str,
    target: str | None = None,
    request_id: str | None = None,
    write: bool = False,
) -> RingError:
    """Decodes the payload of an ERROR frame into the refusal a caller sees. ``write`` is True for
    a keyed write or a batch operation, the only calls whose write_outcome is read, and then only
    on UNAVAILABLE, the one code a server writes it on; a word on any other code, or on a read, is
    not passed on. A payload that is not a ring error is a ProtocolError naming why."""
    frame = decode_ring_error_frame(payload)
    word = frame.write_outcome if write and ring_code_name(frame.code) == "UNAVAILABLE" else None
    return ring_error_of(
        message=frame.message,
        ring_code=frame.code,
        operation=operation,
        target=target,
        request_id=request_id,
        detail=frame.detail,
        write_outcome=word,
    )


def is_expired(error: object) -> bool:
    """Whether ``error`` is the NOT_FOUND of a document that exists but is past its expire time. It
    reads the detail, never the message."""
    return (
        isinstance(error, RingError)
        and error.code == "NOT_FOUND"
        and error.detail is not None
        and error.detail.expired is True
    )


def is_ring_not_found(error: object) -> bool:
    """Whether ``error`` is a ring node's NOT_FOUND."""
    return isinstance(error, RingError) and error.code == "NOT_FOUND"


def refusal_of(error: object) -> RingError | None:
    """The refusal found at ``error`` or in its chain of causes, or None when none of them is
    one."""
    at: object = error
    for _ in range(16):
        if at is None:
            return None
        if isinstance(at, RingError):
            return at
        at = at.__cause__ if isinstance(at, BaseException) else None
    return None


def with_write_outcome(error: RingError, word: WriteOutcome) -> RingError:
    """The same refusal with another write_outcome word: the word describes the frame it came on,
    and a call that sent more than once reports the least certain of all its sends."""
    return ring_error_of(
        message=error.message,
        ring_code=error.ring_code,
        operation=error.operation,
        target=error.target,
        request_id=error.request_id,
        detail=error.detail,
        write_outcome=word,
    )


# The phrase of the server's refusal for a bucket id it does not have.
_UNKNOWN_BUCKET_ID = "no bucket has the id"


def stale_bucket_id(refusal: RingError) -> bool:
    """Whether ``refusal`` says the bucket id the request carried is unknown, which is what a
    cached header answers after the bucket was dropped and created again."""
    return (
        refusal.code in ("PERMISSION_DENIED", "NOT_FOUND") and _UNKNOWN_BUCKET_ID in refusal.message
    )


def stale_header(refusal: RingError) -> bool:
    """Whether ``refusal`` is one a freshly described header can fix: the schema moved, or the
    bucket id is unknown."""
    return refusal.code == "SCHEMA_NOT_CURRENT" or stale_bucket_id(refusal)
