# SPDX-License-Identifier: Apache-2.0
"""The plan of a get-many: which keys go in which frame. The function has no connection, no clock
and no client, so every driver shares its rules through the committed routing vectors
(clients/testdata/driver-vectors/ring-routing.json, the plans). The Go driver's planFrames is the
reference; where this file and a vector row disagree, the row wins.

Nothing here is public yet: the client that calls it is a later unit.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Final

from hoarddb.ring._constants import LIMIT

# The fewest keys a get-many must hold before the driver splits it by owner. The Go driver measured
# clusters of 3 and 5 nodes at replication factors 1 and 3 and found splitting by owner faster at
# every batch from 2 to 255 keys; the same constant stands here until a Python measurement says
# otherwise.
GET_MANY_SPLIT_MIN: Final = 2

# The most keys one RING_GET_MANY frame carries: the wire refuses a 256th.
GET_MANY_FRAME_KEYS: Final = LIMIT["MaxGetManyKeys"]

# The member name of the dialled node, which carries the keys no routed member can.
DIALLED: Final = ""


@dataclass(frozen=True, slots=True)
class PlanKey:
    """One key of a get-many as the plan sees it: its place in the caller's list, the member ids
    of its copy set best first with the members the cluster marks down removed, and whether it was
    sent as local (any ready copy may answer it)."""

    index: int
    copies: tuple[str, ...]
    local: bool


@dataclass(frozen=True, slots=True)
class PlanFrame:
    """The keys one frame carries and the member that should answer it; member "" is the dialled
    node, unrouted."""

    member: str
    keys: list[int]


@dataclass(frozen=True, slots=True)
class FramePlan:
    """What plan_frames made of one get-many call. ``frames`` is one frame per member, ordered by
    member id ascending with the dialled node last, and the keys ascending inside a frame.
    ``unreachable`` is the keys no frame could carry, ascending."""

    frames: list[PlanFrame]
    unreachable: list[int]


def _byte_order(member: str) -> bytes:
    # Member ids are ASCII, so the bytes of the id and its code points order the same way; the
    # bytes are what the wire and the other drivers compare.
    return member.encode("utf-8")


def _first_usable(key: PlanKey, usable: Callable[[str], bool]) -> str:
    """The first member of the key's copy set the client can use, or "" for the dialled node when
    there is none."""
    return next((member for member in key.copies if usable(member)), DIALLED)


def _place_local_keys(
    local: Sequence[PlanKey], usable: Callable[[str], bool], by_member: dict[str, list[int]]
) -> None:
    """Covers the keys sent as local with as few members as their copy sets allow: the member that
    is a usable copy of the most keys still unplaced takes them all, and so on. A tie goes to the
    smallest member id, so every driver makes the same plan. A key with no usable copy goes to the
    dialled node."""
    unplaced: list[PlanKey] = []
    for key in local:
        if _first_usable(key, usable) == DIALLED:
            by_member.setdefault(DIALLED, []).append(key.index)
        else:
            unplaced.append(key)
    while unplaced:
        covers: dict[str, int] = {}
        for key in unplaced:
            for member in key.copies:
                if usable(member):
                    covers[member] = covers.get(member, 0) + 1
        chosen = min(covers, key=lambda member: (-covers[member], _byte_order(member)))
        rest: list[PlanKey] = []
        for key in unplaced:
            if chosen in key.copies:
                by_member.setdefault(chosen, []).append(key.index)
            else:
                rest.append(key)
        unplaced = rest


def plan_frames(
    keys: Sequence[PlanKey],
    split_min: int,
    usable: Callable[[str], bool],
    members: Sequence[str],
) -> FramePlan:
    """Turns the keys of one get-many into the frames that carry them. A call under ``split_min``
    keys is one frame to the dialled node. From ``split_min`` up, a key not sent as local goes to
    the first member of its copy set that ``usable`` accepts, and to the dialled node when there is
    none; the keys sent as local are then covered with as few members as their copy sets allow.

    ``usable`` says whether this client can use a member for the call, and is asked about "" for the
    dialled node. The dialled node carries its keys only while it is usable: otherwise they move to
    the usable member with the smallest id among ``members`` (every member of the view), which
    forwards them as the dialled node would have; and with no member usable they are unreachable. A
    key is never sent to a member outside its copy set while the dialled node can take it."""
    by_member: dict[str, list[int]] = {}
    if keys and len(keys) < split_min:
        by_member[DIALLED] = [key.index for key in keys]
    elif keys:
        local: list[PlanKey] = []
        for key in keys:
            if key.local:
                local.append(key)
            else:
                by_member.setdefault(_first_usable(key, usable), []).append(key.index)
        _place_local_keys(local, usable, by_member)

    unreachable: list[int] = []
    dialled = by_member.get(DIALLED)
    if dialled and not usable(DIALLED):
        del by_member[DIALLED]
        stand_in = min(
            (member for member in members if usable(member)), key=_byte_order, default=None
        )
        if stand_in is None:
            unreachable.extend(dialled)
        else:
            by_member.setdefault(stand_in, []).extend(dialled)

    # The dialled node last, the rest by member id; local and moved keys were added after a
    # member's own, so each frame is put back in the caller's order.
    carriers = sorted(by_member, key=lambda member: (member == DIALLED, _byte_order(member)))
    frames = [PlanFrame(member=member, keys=sorted(by_member[member])) for member in carriers]
    return FramePlan(frames=frames, unreachable=sorted(unreachable))


def cut_frames(frames: Sequence[PlanFrame], max_keys: int = GET_MANY_FRAME_KEYS) -> list[PlanFrame]:
    """Cuts each frame of a plan into frames of at most ``max_keys`` keys (the wire's 255), keeping
    the order of the frames and of the keys: the first cut of a member holds its earliest keys."""
    if max_keys < 1:
        raise ValueError(f"a frame holds at least 1 key, and the cut size is {max_keys}")
    return [
        PlanFrame(member=frame.member, keys=frame.keys[start : start + max_keys])
        for frame in frames
        for start in range(0, len(frame.keys), max_keys)
    ]
