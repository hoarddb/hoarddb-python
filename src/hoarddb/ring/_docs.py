# SPDX-License-Identifier: Apache-2.0
"""The types of the document and store methods of a RingBucket: what a write answers with and the
changes an update names. The requests themselves are built in ``_document_requests`` and
``_store_requests``."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

# The scalar fields of one document, by declared field name. A store field is not a member of one.
RingDoc = Mapping[str, Any]


@dataclass(frozen=True, slots=True, kw_only=True)
class RingUpdate:
    """The changes of one update statement. Each member maps a field name to its operand, except
    ``unset`` (field names) and ``rename`` (field name to the declared field it moves to). A field
    is named by at most one operation, and all of it applies in one write or none of it does."""

    # Replaces the value of each field.
    set: Mapping[str, Any] | None = None
    # Removes each field.
    unset: list[str] | None = None
    # Adds a number to each field; a missing field takes the amount.
    inc: Mapping[str, Any] | None = None
    # Multiplies each field; a missing field takes zero of the factor's type.
    mul: Mapping[str, Any] | None = None
    # Keeps the smaller of the stored value and the operand.
    min: Mapping[str, Any] | None = None
    # Keeps the larger of the stored value and the operand.
    max: Mapping[str, Any] | None = None
    # Appends one value to each array field.
    push: Mapping[str, Any] | None = None
    # Appends one value to each array field unless an equal one is there.
    add_to_set: Mapping[str, Any] | None = None
    # Moves the value of each field into the declared field named by its string.
    rename: Mapping[str, str] | None = None


@dataclass(frozen=True, slots=True)
class RingWriteResult:
    """What one write answered. A member the reply did not carry is None."""

    # ``applied``, ``applied_degraded``, ``not_applied`` or ``unknown``, as the owner said it.
    outcome: str | None = None
    # How many copies confirmed the write.
    copies: int | None = None
    # The log position of the write, ``epoch:seq``.
    position: str | None = None
    # The owner answered from its record of an earlier send of the same request id.
    deduped: bool = False
    # A guard held the write back. ``reason`` and ``guard_field`` say why.
    not_applied: bool = False
    reason: str | None = None
    guard_field: str | None = None
    # The document a ``return_`` asked for, as BSON bytes.
    document: bytes | None = None
    document_truncated: bool = False


@dataclass(frozen=True, slots=True)
class RingIncAfter:
    """An element an ``inc_after`` answers with, and the write's result."""

    # The element as it stands after the add, as BSON bytes.
    element: bytes | None
    result: RingWriteResult
