# SPDX-License-Identifier: Apache-2.0
"""The three many-element store verbs (push_many, push_heap_many, put_many): the argument of each,
byte for byte against the corpus rows, the declared store types each works on, the bounds of one
call and the owner's refusal coming back as it was sent. The Go driver's push_many_test.go is the
reference, and Node's ring-store-many tests read the same way."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import pytest

import faketls
from aiokit import aio
from docscene import answering, doc_scene, refusing
from hoarddb import errors
from hoarddb.ring import HeapEntry, KeyedEntry
from hoarddb.ring._errors import RingError
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-store-many-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


def purchases() -> list[dict[str, object]]:
    return [
        {"Item": "coffee", "Qty": 1},
        {"Item": "tea", "Qty": 2},
        {"Item": "cake", "Qty": 1},
    ]


def jobs() -> list[HeapEntry]:
    return [
        HeapEntry("job-1", 7, {"Task": "send", "Tries": 0}),
        HeapEntry("job-2", 3, {"Task": "resize", "Tries": 0}),
        HeapEntry("job-3", 7, {"Task": "index", "Tries": 1}),
    ]


def friends() -> list[KeyedEntry]:
    return [
        KeyedEntry("grace", {"Since": 2024}),
        KeyedEntry("alan", {"Since": 2023}),
        KeyedEntry("linus", {"Since": 2022}),
    ]


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_push_many_sends_the_frame_of_the_row_push_many_to_a_fifo(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.push_many("ada", "Purchases", purchases())
        assert scene.bodies()[0].hex() == row_body("ring store: push many to a fifoStore")


@aio
async def test_push_heap_many_sends_the_frame_of_the_row_push_many_to_a_heap(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.push_heap_many("ada", "Jobs", jobs())
        assert scene.bodies()[0].hex() == row_body("ring store: push many to a heapStore")


@aio
async def test_put_many_sends_the_frame_of_the_row_put_many_to_a_hash(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.put_many("ada", "Friends", friends())
        assert scene.bodies()[0].hex() == row_body("ring store: put many to a hashStore")


@aio
async def test_a_store_handle_sends_the_same_argument_as_the_bucket_call(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(), answering(), answering()]) as scene,
    ):
        ada = scene.bucket.entity("ada")
        await ada.store("Purchases").push_many(purchases())
        await ada.store("Jobs").push_heap_many(jobs())
        await scene.bucket.field("ada", "Friends").put_many(friends())
        assert scene.bodies()[0].hex() == row_body("ring store: push many to a fifoStore")
        assert scene.bodies()[1].hex() == row_body("ring store: push many to a heapStore")
        assert scene.bodies()[2].hex() == row_body("ring store: put many to a hashStore")


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_each_many_verb_refuses_a_field_whose_declared_store_type_it_does_not_work_on(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        cases: list[tuple[Callable[[], Awaitable[object]], str]] = [
            (lambda: scene.bucket.push_many("ada", "Jobs", purchases()), "heapStore"),
            (lambda: scene.bucket.push_many("ada", "Friends", purchases()), "hashStore"),
            (lambda: scene.bucket.push_heap_many("ada", "Purchases", jobs()), "fifoStore"),
            (lambda: scene.bucket.put_many("ada", "Purchases", friends()), "fifoStore"),
            (lambda: scene.bucket.put_many("ada", "Jobs", friends()), "heapStore"),
        ]
        for call, declared in cases:
            with pytest.raises(errors.InvalidArgumentError) as refusal:
                await call()
            assert declared in refusal.value.message
            assert "push_many" in refusal.value.message or "put_many" in refusal.value.message
        assert scene.bodies() == []


@aio
async def test_a_many_verb_takes_1_to_1000_elements_and_an_empty_one_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError) as empty:
            await scene.bucket.push_many("ada", "Purchases", [])
        assert "1 to 1000 elements and this one has none" in empty.value.message
        with pytest.raises(errors.InvalidArgumentError) as many:
            await scene.bucket.push_many("ada", "Purchases", [{"n": 1}] * 1001)
        assert "1001 elements" in many.value.message
        with pytest.raises(errors.InvalidArgumentError) as keyed:
            await scene.bucket.put_many(
                "ada", "Friends", [KeyedEntry(key="k", element={"n": 1})] * 1001
            )
        assert "1 to 1000" in keyed.value.message
        assert scene.bodies() == []


@aio
async def test_a_refused_element_is_named_by_its_index_and_the_list_it_came_from(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError) as key:
            await scene.bucket.put_many(
                "ada", "Friends", [KeyedEntry("grace", {"a": 1}), KeyedEntry("", {"a": 1})]
            )
        assert "element 1 (kvs[1])" in key.value.message
        assert "1 to 1024" in key.value.message
        with pytest.raises(errors.InvalidArgumentError) as element:
            await scene.bucket.push_many("ada", "Purchases", [{"a": 1}, 42])
        assert "element 1 (vs[1])" in element.value.message
        with pytest.raises(errors.InvalidArgumentError) as entry:
            await scene.bucket.push_heap_many("ada", "Jobs", [HeapEntry("", 1, {"a": 1})])
        assert "element 0 (es[0])" in entry.value.message
        assert scene.bodies() == []


# ---- what the owner says -----------------------------------------------------------------------


@aio
async def test_the_owner_refusal_of_a_many_call_comes_back_as_the_server_sent_it(
    identity: faketls.Identity,
) -> None:
    text = 'put many on field "Friends" of bucket "User": elements 0 and 2 both name key "grace"'
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[refusing("INVALID_ARGUMENT", text)]) as scene,
    ):
        with pytest.raises(RingError) as refusal:
            await scene.bucket.put_many("ada", "Friends", friends())
        assert refusal.value.code == "INVALID_ARGUMENT"
        assert refusal.value.message == text
