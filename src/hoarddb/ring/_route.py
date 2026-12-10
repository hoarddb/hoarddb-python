# SPDX-License-Identifier: Apache-2.0
"""What a call needs to choose a member: the copy set of a slot from the client's view, whether a
failed send left no byte (so another member may be tried) or may have been read (so only a read
goes again), and the last reason a member could not be dialled. Pure functions of the view and of
an error; the client decides what to do with them. The Go driver's ring/view.go and ring/lone.go
are the reference."""

from __future__ import annotations

from hoarddb import errors
from hoarddb.ring._pool import MemberPool
from hoarddb.ring._view import RingView


def ended_after_send(error: object) -> bool:
    """Whether ``error`` says the connection ended, or the answer never came, after the request
    may have left this process."""
    return (
        isinstance(
            error, errors.ConnectionFailedError | errors.ClientClosedError | errors.ProtocolError
        )
        and error.write_outcome != "not_applied"
    )


def never_left(error: object) -> bool:
    """Whether ``error`` left no byte of the request on any connection, so another member may
    still be tried: a dial that failed, a member that left, a connection that closed before the
    frame was written. The caller's own deadline, a closed client and a frame over the limit are
    no member's fault, so they are not."""
    if isinstance(
        error,
        errors.RequestTimeoutError | errors.ClientClosedError | errors.FrameTooLargeError,
    ):
        return False
    return isinstance(error, errors.HoardDBError) and error.write_outcome == "not_applied"


def replication_factors(view: RingView) -> dict[str, int]:
    """The replication factor of each database of the view, by name."""
    return {database.name: database.rf for database in view.topology.databases}


def copies_of(view: RingView, rf: int | None, slot: int) -> tuple[str, ...]:
    """The member ids of the copy set of ``slot`` in a database of replication factor ``rf``, best
    first, with the members the cluster marks down left out: a down member keeps its rank and
    answers nothing. Empty when the database is not in the view (``rf`` None)."""
    if rf is None:
        return ()
    return tuple(
        member.id for member in view.topology.table.copies(slot, rf) if member.state != "down"
    )


def member_ids(view: RingView) -> list[str]:
    """The ids of every member of the view, as the topology lists them (sorted by id)."""
    return [member.id for member in view.topology.members]


def last_dial_error(pool: MemberPool) -> Exception | None:
    """The last reason a dial to the member failed, or None when none did since a connection was
    made."""
    for link in pool.links:
        failure = link.snapshot().last_dial_error
        if failure is not None:
            return failure
    return None
