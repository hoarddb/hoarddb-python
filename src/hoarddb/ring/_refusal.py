# SPDX-License-Identifier: Apache-2.0
"""The two ways the ring codec says no. A request the caller formed that the wire refuses is an
InvalidArgumentError, raised before any byte is sent; bytes the server sent that are not the
canonical layout are a ProtocolError. Both name the member and say what to send instead."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from hoarddb.errors import InvalidArgumentError, ProtocolError


def refuse_request(message: str) -> InvalidArgumentError:
    """A request the writer will not form. Nothing was sent."""
    return InvalidArgumentError(f"{message}. Nothing was sent", operation="encode")


def refuse_bytes(message: str) -> ProtocolError:
    """Bytes that are not the layout the wire module reads and writes."""
    return ProtocolError(message, operation="decode")


_T = TypeVar("_T")
_NOTHING_SENT = ". Nothing was sent"


def wire_refusal_of(refusal: InvalidArgumentError) -> ProtocolError:
    """The ProtocolError that a refusal formed for a request becomes when the bytes arrived
    instead: the same words, without the sentence about what was sent, which is not true of a
    request that was read."""
    return refuse_bytes(refusal.message.removesuffix(_NOTHING_SENT))


def as_wire_refusal(run: Callable[[], _T]) -> _T:
    """Runs a check written for a request the caller forms, on bytes that arrived instead: the
    same rule decides, and its refusal comes out as a ProtocolError."""
    try:
        return run()
    except InvalidArgumentError as refusal:
        raise wire_refusal_of(refusal) from None


def refuse_reply(member: str, problem: str) -> ProtocolError:
    """A topology reply that is not the layout the node writes: the member of the reply that is
    wrong and what is wrong with it. The caller of a request cannot act on a reply it cannot
    trust, so the text sends the report to the operator of the node."""
    return refuse_bytes(
        f"{member}: {problem}. Report this reply, with the version of the node that sent it, "
        "to the node's operator"
    )
