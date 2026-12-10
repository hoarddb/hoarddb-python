# SPDX-License-Identifier: Apache-2.0
"""The shape of one canonical document's member table. The tables themselves are generated into
``_constants.py`` from ring-constants.json."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

# The BSON types a member is written as. "any" is a type-tagged value.
MemberType = Literal[
    "string", "int32", "int64", "double", "bool", "binary", "document", "array", "any"
]


@dataclass(frozen=True, slots=True)
class MemberSpec:
    """One member of a canonical document, in the order the wire writes it."""

    name: str
    type: MemberType
    # Absent rather than written at its zero.
    optional: bool = False
    # A required array is written even when it is empty.
    written_when_empty: bool = False
    # An optional scalar that is a pointer on the wire: a present zero is written.
    present_zero_written: bool = False
    # What an array holds: a member type.
    element: MemberType | None = None
    # The document an array of documents holds.
    element_document: str | None = None


@dataclass(frozen=True, slots=True)
class DocumentSpec:
    """One canonical document: its name in the wire module and its members in layout order."""

    name: str
    members: tuple[MemberSpec, ...]
