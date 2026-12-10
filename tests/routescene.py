# SPDX-License-Identifier: Apache-2.0
"""A fake cluster of three ring members for the routing tests, and a client dialled at node-a.
Every member answers a describe with the bucket's header, a get-many frame with one found document
per key (the document's _id_ is the hex of the encoded id, so a test can tell which key an answer
belongs to), and a lone keyed frame with an applied write or a found document. A test hooks a
member to answer otherwise. Nothing here knows how the client routes: it records what each member
was sent. Node's ring-route-scene, for the asyncio client."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import faketls
import rawbson
from clusterrig import Cluster, ClusterMember, start_cluster
from docscene import USER_FIELDS, describing
from hoarddb._bson import deserialize
from hoarddb._core import frame
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import RingClient, RingClientOptions
from hoarddb.ring._constants import OPCODE
from hoarddb.ring._get_many import RingGetManyRequest, decode_ring_get_many
from hoarddb.ring._keyed import BatchRequest, RingKeyedRequest, decode_ring_batch, decode_ring_keyed
from hoarddb.ring._primitives import encode_string_id
from hoarddb.ring._slot import ring_slot
from hoarddb.ring._topology import RingTopology, decode_ring_topology, ring_owner_of
from ringserver import RING_REPLY, FakeConnection, Harness

MEMBER_IDS = ["node-a", "node-b", "node-c"]
ADMIN = OPCODE["OpRingAdmin"]
GET_MANY = OPCODE["OpRingGetMany"]
KEYED = OPCODE["OpRingKeyed"]
BATCH = OPCODE["OpRingBatch"]


@dataclass
class SeenGetMany:
    """A get-many frame as a member received it."""

    member: str
    request: RingGetManyRequest
    request_id: bytes


@dataclass
class SeenKeyed:
    """A lone keyed frame as a member received it."""

    member: str
    request: RingKeyedRequest
    request_id: bytes


@dataclass
class SeenBatch:
    """A RING_BATCH frame as a member received it, with its operations decoded."""

    member: str
    request: BatchRequest
    request_id: bytes

    @property
    def ids(self) -> list[str]:
        """The encoded document ids of the operations, in queue order."""
        return [operation.encoded_id.hex() for operation in self.request.ops]


OnGetMany = Callable[[SeenGetMany, frame.Frame, FakeConnection], bool]
OnKeyed = Callable[[str, RingKeyedRequest, frame.Frame, FakeConnection], bool]
OnBatch = Callable[[SeenBatch, frame.Frame, FakeConnection], bool]
OnTopology = Callable[[str, frame.Frame, FakeConnection], bool]


def found_document(doc_id: str) -> bytes:
    """The document a found key answers with."""
    return rawbson.document(rawbson.string_element("_id_", encode_string_id(doc_id).hex()))


def document_id(document: bytes) -> str:
    """The ``_id_`` a found document of this scene carries, as the hex of the encoded id."""
    return str(deserialize(document)["_id_"])


def found_answers(request: RingGetManyRequest) -> bytes:
    """The scene's reply to a get-many: one found answer for each key."""
    answers = [
        {
            "reply": write_canonical(
                "RingReplyDoc",
                {
                    "found": True,
                    "elements": [
                        rawbson.document(rawbson.string_element("_id_", read.encoded_id.hex()))
                    ],
                },
            )
        }
        for read in request.reads
    ]
    return write_canonical("RingReplyDoc", {"outcome": "ok", "answers": answers})


def batch_applied(count: int) -> bytes:
    """The scene's reply to a RING_BATCH frame: one applied answer per operation."""
    answers = [
        {"reply": write_canonical("RingReplyDoc", {"write_outcome": "applied"})}
        for _ in range(count)
    ]
    return write_canonical("RingReplyDoc", {"outcome": "ok", "answers": answers})


def _apply_each(seen: SeenBatch, received: frame.Frame, on: FakeConnection) -> None:
    on.reply(RING_REPLY, received.request_id, batch_applied(len(seen.request.ops)))


def hex_of(doc_id: str) -> str:
    return encode_string_id(doc_id).hex()


@dataclass
class RouteScene:
    client: RingClient
    cluster: Cluster
    get_many: list[SeenGetMany] = field(default_factory=list[SeenGetMany])
    keyed: list[SeenKeyed] = field(default_factory=list[SeenKeyed])
    batch: list[SeenBatch] = field(default_factory=list[SeenBatch])
    # The scene places keys from the reply it serves, decoded once: a table is 8192 rows.
    _placed: RingTopology | None = None

    def _view(self) -> RingTopology:
        if self._placed is None:
            self._placed = decode_ring_topology(self.cluster.reply())
        return self._placed

    def get_many_at(self, member: str) -> list[SeenGetMany]:
        """The get-many frames a member received, in arrival order."""
        return [seen for seen in self.get_many if seen.member == member]

    def keyed_at(self, member: str) -> list[SeenKeyed]:
        """The lone keyed requests a member received, in arrival order."""
        return [seen for seen in self.keyed if seen.member == member]

    def batches_at(self, member: str) -> list[SeenBatch]:
        """The RING_BATCH frames a member received, in arrival order."""
        return [seen for seen in self.batch if seen.member == member]

    def topology_requests(self) -> int:
        """The topology requests the whole cluster received."""
        return self.cluster.asked_total()

    def frames_at(self, member: str, opcode: int) -> list[frame.Frame]:
        """Every frame of one opcode a member received besides topology."""
        return [seen for seen in self.cluster.by_id(member).frames if seen.opcode == opcode]

    def _owner_of(self, database: str, bucket: str, doc_id: str) -> str:
        view = self._view()
        slot = ring_slot(database, bucket, encode_string_id(doc_id))
        owner = ring_owner_of(view, database, slot)
        return "" if owner is None else owner.id

    def keys_owned_by(
        self,
        member: str,
        count: int,
        database: str = "app",
        bucket: str = "User",
        prefix: str = "k",
    ) -> list[str]:
        """The first ``count`` ids ``<prefix>0``, ``<prefix>1``, ... that ``database.bucket`` places
        on ``member`` in this scene's cluster view."""
        found: list[str] = []
        at = 0
        while len(found) < count and at < 100_000:
            if self._owner_of(database, bucket, f"{prefix}{at}") == member:
                found.append(f"{prefix}{at}")
            at += 1
        return found

    def copies_of(self, doc_id: str, database: str = "app", bucket: str = "User") -> list[str]:
        """The ids of the members that hold a copy of ``doc_id`` (the first rf names of its slot),
        best first."""
        view = self._view()
        slot = ring_slot(database, bucket, encode_string_id(doc_id))
        return [member.id for member in view.table.copies(slot, self.cluster.view.rf)]

    async def stop(self, member: str) -> None:
        """Stops a member's listener and drops its connections, as a node that is gone."""
        server = self.cluster.by_id(member).ring.server
        await server.close()


@contextlib.asynccontextmanager
async def route_scene(
    world: Harness,
    *,
    client: Mapping[str, Any] | None = None,
    on_get_many: OnGetMany | None = None,
    on_keyed: OnKeyed | None = None,
    on_batch: OnBatch | None = None,
    on_topology: OnTopology | None = None,
    strangers: Mapping[str, faketls.Identity] | None = None,
    rf: int = 2,
) -> AsyncGenerator[RouteScene]:
    """One client dialled at node-a of a cluster of three. ``strangers`` are members served with a
    key of their own, which the client does not pin. The client holds no view until it routes."""
    scene_get_many: list[SeenGetMany] = []
    scene_keyed: list[SeenKeyed] = []
    scene_batch: list[SeenBatch] = []
    describe = describing(USER_FIELDS)

    def on_ring(member: ClusterMember, received: frame.Frame, on: FakeConnection) -> None:
        if received.opcode == ADMIN:
            describe(received, on)
        elif received.opcode == GET_MANY:
            seen = SeenGetMany(
                member.id, decode_ring_get_many(received.payload), received.request_id
            )
            scene_get_many.append(seen)
            if on_get_many is None or not on_get_many(seen, received, on):
                on.reply(RING_REPLY, received.request_id, found_answers(seen.request))
        elif received.opcode == BATCH:
            batch = SeenBatch(member.id, decode_ring_batch(received.payload), received.request_id)
            scene_batch.append(batch)
            if on_batch is None or not on_batch(batch, received, on):
                _apply_each(batch, received, on)
        elif received.opcode == KEYED:
            request = decode_ring_keyed(received.payload)
            scene_keyed.append(SeenKeyed(member.id, request, received.request_id))
            if on_keyed is not None and on_keyed(member.id, request, received, on):
                return
            members: dict[str, Any] = (
                {"write_outcome": "applied"}
                if request.read is None
                else {"found": True, "elements": [found_document("x")]}
            )
            on.reply(RING_REPLY, received.request_id, write_canonical("RingReplyDoc", members))

    def topology_of(member: ClusterMember, received: frame.Frame, on: FakeConnection) -> bool:
        return on_topology is not None and on_topology(member.id, received, on)

    cluster = await start_cluster(
        world,
        MEMBER_IDS,
        on_ring=on_ring,
        on_topology=topology_of if on_topology is not None else None,
        identities=strangers,
    )
    cluster.view.rf = rf
    home = cluster.by_id("node-a")
    settings: dict[str, Any] = {"backoff_random": lambda: 0.01, "pool_size": 1}
    settings.update(client or {})
    made = await RingClient.connect(
        RingClientOptions(connection=world.options(home.ring), **settings)
    )
    try:
        yield RouteScene(made, cluster, scene_get_many, scene_keyed, batch=scene_batch)
    finally:
        await made.aclose()
