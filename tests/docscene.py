# SPDX-License-Identifier: Apache-2.0
"""A fake ring node and a client for the document and store tests: one bucket, ``app.User``, whose
header the node answers on describe, and keyed frames answered from a script. The frames the node
saw are kept so a test can read the request a method sent, or the bytes of its body after the
20-byte prologue. Node's ring-doc-scene, one for one."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from typing import Any

import rawbson
from hoarddb._core import frame, opcodes
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import RingClient, RingClientOptions
from hoarddb.ring._constants import CODES, OPCODE
from hoarddb.ring._keyed import RingKeyedRequest, decode_ring_keyed
from ringserver import RING_REPLY, FakeConnection, Harness

ADMIN = 221
KEYED = 220
BATCH = 224
PROLOGUE_BYTES = 20
TOPOLOGY = OPCODE["OpRingTopology"]

Answer = Callable[[frame.Frame, FakeConnection], None]
Field = dict[str, Any]

# The fields most tests use: two scalars and the stores a bucket of an entity carries.
USER_FIELDS: list[Field] = [
    {"id": 1, "name": "_id_", "type": "any"},
    {"id": 2, "name": "Name", "type": "string"},
    {"id": 3, "name": "Age", "type": "int"},
    {"id": 4, "name": "Friends", "type": "hashStore"},
    {"id": 5, "name": "Purchases", "type": "fifoStore"},
    {"id": 6, "name": "Jobs", "type": "heapStore"},
    {"id": 7, "name": "Recipes", "type": "btreeStore"},
]


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def describing(fields: list[Field], bucket_id: str = "1f4a2c9b7de30015") -> Answer:
    """The node answers a describe with this header."""
    payload = write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": bucket_id,
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": fields,
        },
    )
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def answering(**members: Any) -> Answer:
    """The node answers a keyed frame with a RING_REPLY of these members."""
    payload = write_canonical("RingReplyDoc", members or {"write_outcome": "applied"})
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def refusing(code: str, message: str) -> Answer:
    """The node refuses a keyed frame with this code."""
    payload = rawbson.document(
        rawbson.element(0x10, "code", rawbson.int32(code_of(code))),
        rawbson.string_element("message", message),
    )
    return lambda received, on: on.reply(opcodes.ERROR, received.request_id, payload)


@dataclass
class DocScene:
    client: RingClient
    bucket: RingBucket
    # Every ring frame the node saw.
    frames: list[frame.Frame] = field(default_factory=list[frame.Frame])

    def keyed(self) -> list[RingKeyedRequest]:
        """The keyed requests among the frames, decoded."""
        return [decode_ring_keyed(seen.payload) for seen in self.frames if seen.opcode == KEYED]

    def bodies(self) -> list[bytes]:
        """The body of each keyed frame after its 20-byte prologue, as the vectors write it."""
        return [seen.payload[PROLOGUE_BYTES:] for seen in self.frames if seen.opcode == KEYED]

    def batches(self) -> list[frame.Frame]:
        """Every RING_BATCH frame the node saw."""
        return [seen for seen in self.frames if seen.opcode == BATCH]

    def describes(self) -> int:
        """How many describe frames the node saw."""
        return sum(1 for seen in self.frames if seen.opcode == ADMIN)


@contextlib.asynccontextmanager
async def doc_scene(
    world: Harness,
    *,
    fields: list[Field] | None = None,
    bucket_id: str = "1f4a2c9b7de30015",
    keyed: list[Answer] | None = None,
    admin: list[Answer] | None = None,
    batch: list[Answer] | None = None,
    **options: Any,
) -> AsyncGenerator[DocScene]:
    """One client over one fake node. ``keyed`` is what the node says to each keyed frame in
    order, ``admin`` what it says to each describe after the first."""
    admin_script = [describing(fields or USER_FIELDS, bucket_id), *(admin or [])]
    keyed_script = list(keyed or [])
    batch_script = list(batch or [])
    seen: list[frame.Frame] = []

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        # A node that cannot say who owns what: the client has no view and every call goes to
        # this node.
        if received.opcode == TOPOLOGY:
            refusing("INVALID_ARGUMENT", "this scene serves no topology")(received, on)
            return
        seen.append(received)
        if received.opcode == BATCH:
            script = batch_script
        else:
            script = admin_script if received.opcode == ADMIN else keyed_script
        if not script:
            raise AssertionError(
                f"the node was sent an unscripted frame (opcode {received.opcode}, "
                f"number {len(seen)})"
            )
        script.pop(0)(received, on)

    ring = await world.ring(on_ring=on_ring)
    settings: dict[str, Any] = {"backoff_random": lambda: 0.01}
    settings.update(options)
    client = await RingClient.connect(RingClientOptions(connection=world.options(ring), **settings))
    try:
        yield DocScene(client, client.bucket("app", "User"), seen)
    finally:
        await client.aclose()
