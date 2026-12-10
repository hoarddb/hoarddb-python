# SPDX-License-Identifier: Apache-2.0
"""A one-node fake ring for the README quickstart: it runs the real login (Argon2id on both
halves, so the client's default derivation is the one under test), creates a database and a bucket,
and keeps what the quickstart writes, so that a read returns what was written and a pop returns
what was pushed. It is not a server: it answers the handful of frames the quickstart sends and
refuses the rest. The quickstart unit tests and scripts/smoke_dist.py both start it. Node's
quickstart-rig, for the asyncio client."""

from __future__ import annotations

import contextlib
import tempfile
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import faketls
import rawbson
from fakescram import FakeScramNode, salt_of
from hoarddb._bson import deserialize
from hoarddb._core import opcodes
from hoarddb.ring._argon2 import derive_salted_password
from hoarddb.ring._canonical import read_canonical, write_canonical
from hoarddb.ring._constants import OPCODE, VERB, WRITE_CLASS
from hoarddb.ring._keyed import decode_ring_keyed
from ringserver import RING_REPLY, FakeConnection, Harness, harness


@dataclass
class QuickstartRig:
    """What a program under test needs to reach the rig, and what the rig saw."""

    # ``127.0.0.1:port``, the address the quickstart dials.
    address: str
    # The ``SHA256:...`` fingerprint the server logs.
    fingerprint: str
    password: str
    # What each request the quickstart sent was, in order, for example ``create_database app``.
    seen: list[str] = field(default_factory=list[str])

    def environment(self, home: Path) -> dict[str, str]:
        """The variables the quickstart reads, and a home with no known_servers file in it."""
        return {
            "HOARDDB_ROOT_PASSWORD": self.password,
            "HOARDDB_FINGERPRINT": self.fingerprint,
            "HOARDDB_ADDR": self.address,
            "HOME": str(home),
        }


def _string_value(value: bytes) -> str:
    """The text of a typed string value: the type byte, a length and the text with its zero."""
    length = int.from_bytes(value[1:5], "little", signed=True)
    return value[5 : 5 + length - 1].decode("utf-8")


@contextlib.asynccontextmanager
async def quickstart_rig(password: str = "choose-a-long-password") -> AsyncGenerator[QuickstartRig]:
    """Starts the rig and stops it on the way out."""
    with tempfile.TemporaryDirectory(prefix="hoarddb-rig-") as directory:
        identity = faketls.make_identity(Path(directory), "ring")
        async with harness(identity) as world:
            yield await _start(world, identity, password)


async def _start(world: Harness, identity: faketls.Identity, password: str) -> QuickstartRig:
    declared: list[dict[str, Any]] = []
    stored: dict[str, str] = {}
    queues: dict[int, list[bytes]] = {}
    last_id: list[str] = [""]
    rig = QuickstartRig("", identity.fingerprint, password)

    def on_ring(received: Any, on: FakeConnection) -> None:
        def reply(members: dict[str, Any]) -> None:
            on.reply(RING_REPLY, received.request_id, write_canonical("RingReplyDoc", members))

        def refuse(message: str) -> None:
            payload = rawbson.document(
                rawbson.element(0x10, "code", rawbson.int32(1)),
                rawbson.string_element("message", message),
            )
            on.reply(opcodes.ERROR, received.request_id, payload)

        def name_of(field_id: int) -> str:
            return next(
                (item["name"] for item in declared if item["id"] == field_id), f"#{field_id}"
            )

        if received.opcode == OPCODE["OpRingTopology"]:
            refuse("this rig serves no topology")
        elif received.opcode == OPCODE["OpRingAdmin"]:
            command = deserialize(received.payload)["cmd"]
            if command == "create_database":
                request = read_canonical("adminCreateDatabaseDoc", received.payload, "request")
                rig.seen.append(f"create_database {request['name']}")
                answer = write_canonical(
                    "adminDatabaseReplyDoc",
                    {"cmd": command, "database_id": 1, "rf": 1, "storage": "disk"},
                )
                on.reply(RING_REPLY, received.request_id, answer)
            elif command in ("create_bucket", "describe_bucket"):
                if command == "create_bucket":
                    request = read_canonical("adminCreateBucketDoc", received.payload, "request")
                    rig.seen.append(f"create_bucket {request['name']}")
                    declared.clear()
                    declared.append({"id": 1, "name": "_id_", "type": "any"})
                    for item in request["fields"]:
                        declared.append(
                            {"id": len(declared) + 1, "name": item["name"], "type": item["type"]}
                        )
                header = {
                    "cmd": command,
                    "bucket_id": "1f4a2c9b7de30015",
                    "state": "active",
                    "decl_version": 1,
                    "schema_version_seen": 1,
                    "fields": declared,
                }
                on.reply(
                    RING_REPLY, received.request_id, write_canonical("adminBucketReplyDoc", header)
                )
            else:
                refuse(f"this rig does not run {command}")
        elif received.opcode != OPCODE["OpRingKeyed"]:
            refuse("this rig answers the quickstart only")
        else:
            keyed = decode_ring_keyed(received.payload)
            write = keyed.write
            if write is not None and write.klass == WRITE_CLASS["OpUpsert"]:
                rig.seen.append("upsert")
                last_id[0] = "".join(
                    ch for ch in write.encoded_id.decode("latin-1") if " " <= ch <= "~"
                )
                for entry in write.fields or []:
                    assert entry.value is not None
                    stored[name_of(entry.field_id)] = _string_value(entry.value)
                reply({"write_outcome": "applied"})
            elif write is not None and write.klass == WRITE_CLASS["OpStoreVerb"]:
                entries = write.fields or []
                assert len(entries) == 1
                entry = entries[0]
                assert entry.value is not None
                if entry.verb == VERB["VerbPush"]:
                    rig.seen.append(f"push {name_of(entry.field_id)}")
                    element = read_canonical("ElementArgDoc", entry.value, "request")["v"]
                    queues.setdefault(entry.field_id, []).append(element)
                    reply({"write_outcome": "applied"})
                elif entry.verb == VERB["VerbPop"]:
                    rig.seen.append(f"pop {name_of(entry.field_id)}")
                    queue = queues.get(entry.field_id, [])
                    if queue:
                        reply(
                            {"write_outcome": "applied", "found": True, "elements": [queue.pop(0)]}
                        )
                    else:
                        reply({"write_outcome": "applied", "found": False})
                else:
                    refuse(f"this rig does not run verb {entry.verb}")
            elif keyed.read is not None:
                rig.seen.append("get")
                members = [rawbson.string_element(key, text) for key, text in stored.items()]
                found = rawbson.document(rawbson.string_element("_id_", last_id[0]), *members)
                reply({"found": True, "elements": [found]})
            else:
                refuse("this rig answers the quickstart only")

    node = FakeScramNode("admin", password, salt_of(7), derive=derive_salted_password)
    ring = await world.ring(node=node, on_ring=on_ring)
    rig.address = f"127.0.0.1:{ring.server.port}"
    return rig
