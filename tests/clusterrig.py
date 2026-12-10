# SPDX-License-Identifier: Apache-2.0
"""A fake cluster of several ring members in this process: each is a real TLS listener with the
real login, and every one of them answers a topology request from one shared view the test
changes. A member's frames that are not topology go to the test. Node's ring-cluster, for the
asyncio client. A real cluster is unit 14's."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import faketls
from hoarddb._core import frame
from hoarddb.ring._constants import OPCODE
from hoarddb.ring._topology import decode_ring_topology_request
from ringserver import RING_REPLY, FakeConnection, Harness, Ring
from ringtopology import (
    ReplyParts,
    blob_of,
    database_row,
    int32_of,
    int64_of,
    member_row,
    reply_document,
    rotation,
    table_of,
)

TOPOLOGY = OPCODE["OpRingTopology"]


@dataclass
class ClusterMember:
    id: str
    ring: Ring
    # host:port, the member's client address.
    address: str
    # The (epoch, state_seq) pair of every topology request this member received, in order.
    asked: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])
    # Every other ring frame this member received.
    frames: list[frame.Frame] = field(default_factory=list[frame.Frame])


@dataclass
class ClusterView:
    """The view every member answers topology requests with."""

    epoch: int = 4
    state_seq: int = 9
    # The ids listed as members.
    listed: list[str] = field(default_factory=list[str])
    # The replication factor of database ``app``.
    rf: int = 2


class Cluster:
    def __init__(self, ids: list[str]) -> None:
        self.members: list[ClusterMember] = []
        self.view = ClusterView(listed=list(ids))
        # A test that needs a topology of its own (members the ids do not name) sets this.
        self.reply_with: Callable[[], bytes] | None = None

    def by_id(self, member_id: str) -> ClusterMember:
        for member in self.members:
            if member.id == member_id:
                return member
        raise KeyError(f"no member {member_id}")

    def asked_total(self) -> int:
        return sum(len(member.asked) for member in self.members)

    def reply(self) -> bytes:
        if self.reply_with is not None:
            return self.reply_with()
        listed = sorted(self.view.listed)
        return reply_document(
            ReplyParts(
                epoch=int64_of(self.view.epoch),
                state_seq=int64_of(self.view.state_seq),
                voters=int32_of(len(listed)),
                members=blob_of(
                    *(
                        member_row(2, 1, name, "192.0.2.1:4433", self.by_id(name).address)
                        for name in listed
                    )
                ),
                table=table_of(rotation(len(listed))),
                databases=[database_row("app", 1, self.view.rf)],
            )
        )


OnClusterRing = Callable[[ClusterMember, frame.Frame, FakeConnection], None]
OnClusterLogin = Callable[[ClusterMember, frame.Frame, FakeConnection, int], bool]
# Called for every topology request before the cluster answers; True means the test answered.
OnClusterTopology = Callable[[ClusterMember, frame.Frame, FakeConnection], bool]


async def start_cluster(
    world: Harness,
    ids: list[str],
    *,
    on_ring: OnClusterRing | None = None,
    on_login: OnClusterLogin | None = None,
    on_topology: OnClusterTopology | None = None,
    identities: Mapping[str, faketls.Identity] | None = None,
) -> Cluster:
    cluster = Cluster(ids)
    for member_id in ids:
        slot: dict[str, ClusterMember] = {}

        def login_of(
            received: frame.Frame,
            on: FakeConnection,
            number: int,
            slot: dict[str, ClusterMember] = slot,
        ) -> bool:
            member = slot.get("member")
            return (
                member is not None
                and on_login is not None
                and on_login(member, received, on, number)
            )

        def ring_of(
            received: frame.Frame, on: FakeConnection, slot: dict[str, ClusterMember] = slot
        ) -> None:
            member = slot["member"]
            if received.opcode == TOPOLOGY:
                held = decode_ring_topology_request(received.payload)
                member.asked.append((held.epoch, held.state_seq))
                if on_topology is not None and on_topology(member, received, on):
                    return
                same = (
                    held.epoch != 0
                    and held.epoch == cluster.view.epoch
                    and held.state_seq == cluster.view.state_seq
                )
                payload = (
                    reply_document(
                        ReplyParts(
                            epoch=int64_of(cluster.view.epoch),
                            state_seq=int64_of(cluster.view.state_seq),
                            unchanged=True,
                        )
                    )
                    if same
                    else cluster.reply()
                )
                on.reply(RING_REPLY, received.request_id, payload)
                return
            member.frames.append(received)
            if on_ring is not None:
                on_ring(member, received, on)

        ring = await world.ring(
            identity=(identities or {}).get(member_id), on_ring=ring_of, on_login=login_of
        )
        member = ClusterMember(member_id, ring, f"127.0.0.1:{ring.server.port}")
        slot["member"] = member
        cluster.members.append(member)
    return cluster
