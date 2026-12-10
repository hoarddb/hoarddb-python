# SPDX-License-Identifier: Apache-2.0
"""Entity and store handles (unit 13): an entity or store call sends the same frame as the flat
bucket call, and returns the same answer or the same error. The table below is the whole list of
methods; a method added to the bucket without a handle, or a handle without a bucket call, fails
the last test. ``users["ada"]`` is the only sugar (ruling P14) and is ``users.entity("ada")``.
Node's ring-entity tests, one for one."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import KEYED, answering, doc_scene, refusing
from hoarddb import errors
from hoarddb.ring import HeapEntry, KeyedEntry, RingBucket, RingEntity, RingStore
from hoarddb.ring._docs import RingUpdate
from hoarddb.ring._errors import RingError
from ringserver import harness
from ringsurface import public_methods

Call = Callable[[RingBucket], Awaitable[object]]
ELEMENT = {"Item": "book", "Qty": 1}
LEASE = bytes([0x5C]) * 16


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("entity-id"), "ring")


def one(name: str) -> bytes:
    return rawbson.document(rawbson.string_element(name, "Ada"))


SUM_DOCUMENT = rawbson.document(
    rawbson.element(0x12, "sum", (175).to_bytes(8, "little", signed=True))
)


@dataclass
class Method:
    name: str
    flat: Call
    handle: Call
    answer: dict[str, Any] = field(default_factory=dict[str, Any])


METHODS = [
    Method(
        "entity.insert",
        lambda b: b.insert("ada", {"Name": "Ada", "Age": 36}),
        lambda b: b.entity("ada").insert({"Name": "Ada", "Age": 36}),
    ),
    Method(
        "entity.upsert",
        lambda b: b.upsert("ada", {"Name": "Ada"}),
        lambda b: b["ada"].upsert({"Name": "Ada"}),
    ),
    Method(
        "entity.update",
        lambda b: b.update("ada", RingUpdate(inc={"Age": 1})),
        lambda b: b.entity("ada").update(RingUpdate(inc={"Age": 1})),
    ),
    Method(
        "entity.delete",
        lambda b: b.delete("ada", guard={"Name": "Ada"}),
        lambda b: b.entity("ada").delete(guard={"Name": "Ada"}),
    ),
    Method(
        "entity.get",
        lambda b: b.get("ada"),
        lambda b: b.entity("ada").get(),
        {"found": True, "elements": [one("Name")]},
    ),
    Method(
        "entity.get_fields",
        lambda b: b.get_fields("ada", ["Name"]),
        lambda b: b.entity("ada").get_fields(["Name"]),
        {"found": True, "elements": [one("Name")]},
    ),
    Method(
        "entity.get_expanded",
        lambda b: b.get_expanded("ada", ["Name"], None, False),
        lambda b: b.entity("ada").get_expanded(["Name"], None, False),
        {"found": True, "elements": [one("Name")]},
    ),
    Method(
        "store.push",
        lambda b: b.push("ada", "Purchases", ELEMENT),
        lambda b: b.entity("ada").store("Purchases").push(ELEMENT),
    ),
    Method(
        "store.push_heap",
        lambda b: b.push_heap("ada", "Jobs", "job-1", 7, {"Task": "send"}),
        lambda b: b["ada"].store("Jobs").push_heap("job-1", 7, {"Task": "send"}),
    ),
    Method(
        "store.put",
        lambda b: b.put("ada", "Friends", "grace", {"Name": "Grace"}),
        lambda b: b["ada"].store("Friends").put("grace", {"Name": "Grace"}),
    ),
    Method(
        "store.inc",
        lambda b: b.inc("ada", "Friends", "grace", {"Hits": 2}),
        lambda b: b["ada"].store("Friends").inc("grace", {"Hits": 2}),
    ),
    Method(
        "store.inc_after",
        lambda b: b.inc_after("ada", "Friends", "grace", {"Hits": 2}),
        lambda b: b["ada"].store("Friends").inc_after("grace", {"Hits": 2}),
        {"write_outcome": "applied", "elements": [one("Name")]},
    ),
    Method(
        "store.pop",
        lambda b: b.pop("ada", "Purchases"),
        lambda b: b["ada"].store("Purchases").pop(),
        {"write_outcome": "applied", "found": True, "elements": [one("Item")]},
    ),
    Method(
        "store.pop_n",
        lambda b: b.pop_n("ada", "Purchases", 3),
        lambda b: b["ada"].store("Purchases").pop_n(3),
        {"write_outcome": "applied", "elements": [one("Item")]},
    ),
    Method(
        "store.take",
        lambda b: b.take("ada", "Friends", "grace"),
        lambda b: b["ada"].store("Friends").take("grace"),
        {"write_outcome": "applied", "found": True, "elements": [one("Name")]},
    ),
    Method(
        "store.claim",
        lambda b: b.claim("ada", "Purchases", 2),
        lambda b: b["ada"].store("Purchases").claim(2),
        {"write_outcome": "applied", "elements": [one("Item")], "lease": LEASE},
    ),
    Method(
        "store.ack",
        lambda b: b.ack("ada", "Purchases", LEASE),
        lambda b: b["ada"].store("Purchases").ack(LEASE),
    ),
    Method(
        "store.release",
        lambda b: b.release("ada", "Purchases", LEASE),
        lambda b: b["ada"].store("Purchases").release(LEASE),
        {"write_outcome": "applied", "found": True},
    ),
    Method(
        "store.extend",
        lambda b: b.extend("ada", "Purchases", LEASE, 30000),
        lambda b: b["ada"].store("Purchases").extend(LEASE, 30000),
        {"write_outcome": "applied", "found": True},
    ),
    Method(
        "store.lease_get",
        lambda b: b.lease_get("ada", "Purchases", LEASE),
        lambda b: b["ada"].store("Purchases").lease_get(LEASE),
        {"found": True, "elements": [one("Item")], "lease": LEASE},
    ),
    Method(
        "store.push_many",
        lambda b: b.push_many("ada", "Purchases", [ELEMENT]),
        lambda b: b["ada"].store("Purchases").push_many([ELEMENT]),
    ),
    Method(
        "store.push_heap_many",
        lambda b: b.push_heap_many("ada", "Jobs", [HeapEntry("job-1", 7, ELEMENT)]),
        lambda b: b["ada"].store("Jobs").push_heap_many([HeapEntry("job-1", 7, ELEMENT)]),
    ),
    Method(
        "store.put_many",
        lambda b: b.put_many("ada", "Friends", [KeyedEntry("grace", ELEMENT)]),
        lambda b: b["ada"].store("Friends").put_many([KeyedEntry("grace", ELEMENT)]),
    ),
    Method(
        "store.peek",
        lambda b: b.peek("ada", "Purchases", 2),
        lambda b: b["ada"].store("Purchases").peek(2),
        {"elements": [one("Item")]},
    ),
    Method(
        "store.peek_keyed",
        lambda b: b.peek_keyed("ada", "Jobs", 2),
        lambda b: b["ada"].store("Jobs").peek_keyed(2),
        {"elements": [one("Task")], "keys": ["job-1"], "priorities": [7]},
    ),
    Method(
        "store.get",
        lambda b: b.store_get("ada", "Friends", "grace"),
        lambda b: b["ada"].store("Friends").get("grace"),
        {"found": True, "elements": [one("Name")]},
    ),
    Method(
        "store.list",
        lambda b: b.store_list("ada", "Friends", 2),
        lambda b: b["ada"].store("Friends").list(2),
        {"elements": [one("Name")]},
    ),
    Method(
        "store.list_expanded",
        lambda b: b.store_list_expanded("ada", "Friends", 2, None, None, False),
        lambda b: b["ada"].store("Friends").list_expanded(2, None, None, False),
        {"elements": [one("Name")]},
    ),
    Method(
        "store.count",
        lambda b: b.store_count("ada", "Purchases"),
        lambda b: b["ada"].store("Purchases").count(),
        {"count": 1},
    ),
    Method(
        "store.describe",
        lambda b: b.describe_store("ada", "Friends"),
        lambda b: b["ada"].store("Friends").describe(),
        {"aggregate": SUM_DOCUMENT},
    ),
    Method(
        "store.sum",
        lambda b: b.sum("ada", "Friends", "Qty"),
        lambda b: b["ada"].store("Friends").sum("Qty"),
        {"aggregate": SUM_DOCUMENT},
    ),
    Method(
        "store.sum_by",
        lambda b: b.sum_by("ada", "Friends", "Qty", "Kind", 100),
        lambda b: b["ada"].store("Friends").sum_by("Qty", "Kind", 100),
        {"aggregate": SUM_DOCUMENT},
    ),
    Method(
        "store.count_by",
        lambda b: b.count_by("ada", "Friends", "Kind"),
        lambda b: b["ada"].store("Friends").count_by("Kind"),
        {"aggregate": SUM_DOCUMENT},
    ),
]


@pytest.mark.parametrize("method", METHODS, ids=lambda method: method.name)
@aio
async def test_an_entity_or_store_call_sends_the_same_frame_as_the_flat_call(
    identity: faketls.Identity, method: Method
) -> None:
    async with harness(identity) as world:
        async with doc_scene(world, keyed=[answering(**method.answer)]) as flat:
            flat_answer = await method.flat(flat.bucket)
        async with doc_scene(world, keyed=[answering(**method.answer)]) as handled:
            handled_answer = await method.handle(handled.bucket)
    sent = [seen.payload.hex() for seen in flat.frames if seen.opcode == KEYED]
    assert len(sent) == 1, "the flat call sent one keyed frame"
    assert [seen.payload.hex() for seen in handled.frames if seen.opcode == KEYED] == sent
    assert handled_answer == flat_answer, "and returned the same answer"


@aio
async def test_a_handle_sends_nothing_until_a_method_is_called(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        entity = scene.bucket.entity("ada")
        store = entity.store("Purchases")
        sugar = scene.bucket["ada"]
        assert isinstance(entity, RingEntity)
        assert isinstance(store, RingStore)
        assert isinstance(sugar, RingEntity)
        assert (sugar.id, sugar.bucket) == ("ada", scene.bucket)
        assert (store.id, store.field) == ("ada", "Purchases")
        assert entity.bucket is scene.bucket
        assert scene.frames == []


@aio
async def test_a_handle_returns_the_errors_of_the_flat_call_unchanged(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        async with doc_scene(world, keyed=[refusing("PERMISSION_DENIED", "no role")]) as flat:
            with pytest.raises(RingError) as flat_error:
                await flat.bucket.insert("ada", {"Name": "Ada"})
        async with doc_scene(world, keyed=[refusing("PERMISSION_DENIED", "no role")]) as handled:
            with pytest.raises(RingError) as handled_error:
                await handled.bucket["ada"].insert({"Name": "Ada"})
        assert handled_error.value.code == flat_error.value.code
        assert handled_error.value.message == flat_error.value.message
        async with doc_scene(
            world, keyed=[answering(write_outcome="applied", found=False)]
        ) as empty:
            with pytest.raises(errors.NotFoundError):
                await empty.bucket["ada"].store("Purchases").pop()


def methods_of(type_: type) -> list[str]:
    return sorted(public_methods(type_))


def test_the_handles_have_exactly_the_per_document_methods_of_the_bucket() -> None:
    bucket = methods_of(RingBucket)
    not_per_id = ["info", "get_many", "entity", "field", "in_", "keyed"]
    store = [
        "push",
        "push_heap",
        "push_many",
        "push_heap_many",
        "put",
        "put_many",
        "inc",
        "inc_after",
        "pop",
        "pop_n",
        "take",
        "peek",
        "peek_keyed",
        "get",
        "list",
        "list_expanded",
        "count",
        "describe",
        "sum",
        "sum_by",
        "count_by",
        "claim",
        "ack",
        "release",
        "extend",
        "lease_get",
    ]
    # The bucket method names each store handle method stands for; where they differ the handle
    # drops the word store (get, list, list_expanded, count, describe).
    store_on_bucket = [
        name for name in store if name not in ("get", "list", "list_expanded", "count", "describe")
    ] + ["store_get", "store_list", "store_list_expanded", "store_count", "describe_store"]
    documents = sorted(
        name for name in bucket if name not in not_per_id and name not in store_on_bucket
    )
    assert [name for name in methods_of(RingEntity) if name != "store"] == documents
    assert methods_of(RingStore) == sorted(store)
    listed = sorted({method.name.split(".")[1] for method in METHODS})
    assert listed == sorted({*documents, *store}), "the table above lists every one"
