# SPDX-License-Identifier: Apache-2.0
"""plan_frames: the pure split of a get-many's keys by owner. The 14 plans of ring-routing.json are
the reference (the server's own placement code made them, and the Go driver passes the same rows);
the cut of a frame at 255 keys is the wire's limit, which a 256th key breaks."""

from __future__ import annotations

from typing import Any

import pytest

import ringvec
from hoarddb.ring._constants import LIMIT
from hoarddb.ring._plan import (
    GET_MANY_FRAME_KEYS,
    GET_MANY_SPLIT_MIN,
    PlanFrame,
    PlanKey,
    cut_frames,
    plan_frames,
)

VECTORS = ringvec.load_ring_routing()
MEMBER_IDS = [member["id"] for member in VECTORS["members"]]
DOWN = {member["id"] for member in VECTORS["members"] if member["state"] == "down"}


def test_the_routing_vectors_hold_the_14_plans() -> None:
    assert len(VECTORS["plans"]) == 14


@pytest.mark.parametrize("row", VECTORS["plans"], ids=lambda row: str(row["name"]))
def test_plan_frames_makes_the_frames_and_the_unreachable_keys_of_every_plan_row(
    row: dict[str, Any],
) -> None:
    # A key's copy set is its placement's with the members the cluster marks down left out, as a
    # client builds it from its view.
    keys = [
        PlanKey(
            index=index,
            local=bool(key["local"]),
            copies=tuple(
                member
                for member in VECTORS["placements"][key["placement"]]["copies"]
                if member not in DOWN
            ),
        )
        for index, key in enumerate(row["keys"])
    ]

    def usable(member: str) -> bool:
        return bool(row["dialled_usable"]) if member == "" else member in row["usable"]

    plan = plan_frames(keys, int(row["split_min"]), usable, MEMBER_IDS)
    assert [{"member": f.member, "keys": f.keys} for f in plan.frames] == row["frames"]
    assert plan.unreachable == row["unreachable"]


def test_the_split_threshold_is_the_one_the_go_measurement_set_and_a_frame_holds_255_keys() -> None:
    assert GET_MANY_SPLIT_MIN == 2
    assert GET_MANY_FRAME_KEYS == 255
    assert LIMIT["MaxGetManyKeys"] == GET_MANY_FRAME_KEYS


def every_key_on(member: str, count: int) -> list[PlanKey]:
    return [PlanKey(index=index, copies=(member,), local=False) for index in range(count)]


def all_usable(member: str) -> bool:
    return True


def test_a_call_of_no_keys_has_no_frame() -> None:
    plan = plan_frames([], 2, all_usable, ["node-a"])
    assert (plan.frames, plan.unreachable) == ([], [])


def test_a_call_under_the_threshold_is_one_frame_to_the_dialled_node() -> None:
    plan = plan_frames(every_key_on("node-a", 1), 2, all_usable, ["node-a"])
    assert plan.frames == [PlanFrame(member="", keys=[0])]


def test_the_unrouted_frame_goes_last_and_the_members_go_in_id_order() -> None:
    keys = [
        PlanKey(index=0, copies=("node-b",), local=False),
        PlanKey(index=1, copies=(), local=False),
        PlanKey(index=2, copies=("node-a",), local=False),
    ]
    plan = plan_frames(keys, 2, all_usable, ["node-a", "node-b"])
    assert [(f.member, f.keys) for f in plan.frames] == [
        ("node-a", [2]),
        ("node-b", [0]),
        ("", [1]),
    ]


def test_600_keys_of_one_owner_are_three_frames_in_order_255_255_and_90() -> None:
    plan = plan_frames(every_key_on("node-c", 600), 2, all_usable, ["node-a", "node-c"])
    assert [(f.member, len(f.keys)) for f in plan.frames] == [("node-c", 600)]
    frames = cut_frames(plan.frames)
    assert [len(f.keys) for f in frames] == [255, 255, 90]
    assert all(f.member == "node-c" for f in frames)
    assert [index for f in frames for index in f.keys] == list(range(600)), (
        "request order is kept across the cut"
    )


def test_a_frame_is_cut_per_owner_and_the_order_of_the_owners_is_kept() -> None:
    frames = cut_frames(
        [
            PlanFrame(member="node-a", keys=list(range(256))),
            PlanFrame(member="node-b", keys=[256]),
            PlanFrame(member="", keys=[257]),
        ]
    )
    assert [(f.member, len(f.keys)) for f in frames] == [
        ("node-a", 255),
        ("node-a", 1),
        ("node-b", 1),
        ("", 1),
    ]


def test_a_frame_of_exactly_255_keys_is_one_frame_and_no_frame_is_empty() -> None:
    one = cut_frames([PlanFrame(member="node-a", keys=list(range(255)))])
    assert [len(f.keys) for f in one] == [255]
    assert cut_frames([]) == []


def test_cut_frames_refuses_a_cut_size_under_1() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        cut_frames([PlanFrame(member="node-a", keys=[0])], 0)


def test_local_keys_are_covered_by_the_fewest_members_and_a_tie_goes_to_the_smallest_id() -> None:
    keys = [
        PlanKey(index=0, copies=("node-b", "node-a"), local=True),
        PlanKey(index=1, copies=("node-a", "node-c"), local=True),
        PlanKey(index=2, copies=("node-c", "node-b"), local=True),
    ]
    plan = plan_frames(keys, 2, all_usable, ["node-a", "node-b", "node-c"])
    # every member covers two of the three keys, so node-a (the smallest id) takes keys 0 and 1;
    # key 2 is left, node-b and node-c each cover it, and the tie goes to node-b.
    assert [(f.member, f.keys) for f in plan.frames] == [("node-a", [0, 1]), ("node-b", [2])]


def test_when_the_dialled_node_is_not_usable_its_keys_move_to_the_smallest_usable_member() -> None:
    keys = [*every_key_on("node-a", 1), PlanKey(index=1, copies=(), local=False)]

    def usable(member: str) -> bool:
        return member in ("node-b", "node-c")

    plan = plan_frames(keys, 2, usable, ["node-a", "node-b", "node-c"])
    assert [(f.member, f.keys) for f in plan.frames] == [("node-b", [0, 1])]
    assert plan.unreachable == []
    none = plan_frames(keys, 2, lambda member: False, ["node-a", "node-b"])
    assert none.frames == []
    assert none.unreachable == [0, 1]
