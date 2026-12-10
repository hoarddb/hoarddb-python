# SPDX-License-Identifier: Apache-2.0
"""The slot table of a topology reply: the ranking of every one of the 8192 slots, best first, down
members included so a caller can see which one it skips. It holds the members once and two bytes of
rank index for each member of each slot."""

from __future__ import annotations

from array import array
from collections.abc import Sequence
from typing import Final

from hoarddb.ring._constants import LIMIT
from hoarddb.ring._members import MAX_RING_MEMBERS, RingMember, read_shortest_uvarint
from hoarddb.ring._refusal import refuse_reply

SLOTS: Final = LIMIT["Slots"]


class RingSlotTable:
    """The ranking of every slot of the ring. Build one with decode_ring_slot_table."""

    __slots__ = ("_members", "_ranks")

    def __init__(self, members: Sequence[RingMember], ranks: array[int]) -> None:
        self._members = tuple(members)
        # 8192 rows of len(members) indices, best first.
        self._ranks = ranks

    def _row(self, slot: int) -> array[int] | None:
        count = len(self._members)
        if count == 0 or isinstance(slot, bool) or not 0 <= slot < SLOTS:
            return None
        return self._ranks[slot * count : (slot + 1) * count]

    def ranking(self, slot: int) -> list[RingMember]:
        """The whole ranking of a slot, best first, down members included; empty for a slot past
        8191 and for a table that ranks no member."""
        row = self._row(slot)
        return [] if row is None else [self._members[index] for index in row]

    def copies(self, slot: int, replicas: int) -> list[RingMember]:
        """The copy set of a slot: the first ``replicas`` names of its ranking, down names
        included, or all of them when the ranking is shorter. Empty for a factor under 1."""
        row = self._row(slot)
        if row is None or replicas < 1:
            return []
        return [self._members[index] for index in row[:replicas]]

    def owner(self, slot: int, replicas: int) -> RingMember | None:
        """The first member of the copy set whose state is not down. A ranked member outside the
        copy set holds no copy, so it is never the owner even when every copy is down: the slot
        then has none."""
        for member in self.copies(slot, replicas):
            if member.state != "down":
                return member
        return None


EMPTY_TABLE: Final = RingSlotTable((), array("H"))


def decode_ring_slot_table(raw: bytes, members: Sequence[RingMember]) -> RingSlotTable:
    """Reads a wire table whose rank indices count the members of the same reply: for each of the
    8192 slots a count equal to the member count and that many rank indices, each below the member
    count and none twice, every number the shortest form of its uvarint, and no byte after the last
    slot. The length is checked first: a table of m members takes at least one byte for the count
    and one for each rank of every slot, so a shorter one is refused before the ranks, two bytes
    for each member of each slot, are made."""
    count = len(members)
    if count > MAX_RING_MEMBERS:
        raise refuse_reply(
            "table", f"{count} members are ranked and a table ranks at most {MAX_RING_MEMBERS}"
        )
    least = SLOTS * (1 + count)
    if len(raw) < least:
        raise refuse_reply(
            "table",
            f"the table is {len(raw)} bytes and the members listed need at least {least}: a "
            f"count and a rank index for each member of each of {SLOTS} slots",
        )
    ranks = array("H")
    position = 0
    for slot in range(SLOTS):
        listing = read_shortest_uvarint(raw, position)
        if listing is None:
            raise refuse_reply(
                "table",
                f"slot {slot} starts at byte {position} with a count that is cut short or is not "
                "the shortest varint",
            )
        position += listing[1]
        if listing[0] != count:
            raise refuse_reply(
                "table",
                f"slot {slot} lists {listing[0]} names and the reply has {count} ranked members: "
                "a slot lists every member",
            )
        listed: set[int] = set()
        for _ in range(count):
            index = read_shortest_uvarint(raw, position)
            if index is None:
                raise refuse_reply(
                    "table",
                    f"slot {slot} has a rank index at byte {position} that is cut short or is "
                    "not the shortest varint",
                )
            position += index[1]
            if index[0] >= count or index[0] in listed:
                raise refuse_reply(
                    "table",
                    f"slot {slot} names rank index {index[0]}, which is not below the {count} "
                    "members or is named twice",
                )
            listed.add(index[0])
            ranks.append(index[0])
    if position != len(raw):
        raise refuse_reply(
            "table", f"slot {SLOTS - 1} is the last, and {len(raw) - position} more bytes follow it"
        )
    return RingSlotTable(members, ranks)
