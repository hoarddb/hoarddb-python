# SPDX-License-Identifier: Apache-2.0
"""The batch: the RING_BATCH request of the queued operations, the frames a Call cuts them into,
the answers in queue order, and the rules a second call keeps. The Go driver's Batch
(clients/go/ring/batch.go and its tests) is the reference, and Node's ring-batch tests read the
same way."""

from __future__ import annotations

from typing import Any, cast

import pytest

import faketls
import rawbson
import vectors
from aiokit import aio
from batchkit import (
    answering_at,
    applying_each,
    batch_count_of,
    code_of,
    describing_at,
    found_answer,
    refused_answer,
    refusing_whole,
)
from docscene import USER_FIELDS, describing, doc_scene
from hoarddb import errors
from hoarddb.ring import CallOptions, GetManyKey, RingBatchBucket
from hoarddb.ring._errors import RingError
from hoarddb.ring._keyed import BatchRequest, decode_ring_batch, encode_ring_batch
from hoarddb.ring._primitives import Prologue
from hoarddb.ring._reply import decode_ring_reply
from ringkeyedrows import write_of
from ringserver import harness
from ringvec import load_ring_inputs
from routescene import route_scene

INPUTS = load_ring_inputs()
BATCH_ROWS = [row for row in INPUTS["rows"] if row["opcode"] == 224]
REFUSED = {
    "ring batch refused: a count of zero",
    "ring batch refused: a trailing byte",
    "ring batch refused: truncated",
    "ring batch refused: a read class",
    "ring batch refused: a count past the operations",
}


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-batch-id"), "ring")


# ---- the rows of the corpus --------------------------------------------------------------------


def test_every_batch_row_of_the_corpus_encodes_to_its_bytes() -> None:
    assert len(BATCH_ROWS) == 7, "the batch rows of ring-inputs.json"
    for row in BATCH_ROWS:
        form = row["input"]
        prologue = Prologue(
            epoch=form["prologue"]["epoch"],
            state_seq=form["prologue"]["state_seq"],
            deadline_ms=form["prologue"]["deadline_ms"],
        )
        request = BatchRequest(prologue=prologue, ops=[write_of(op) for op in form["ops"]])
        assert encode_ring_batch(request).hex() == row["payload_hex"], row["row"]


def test_every_batch_exchange_of_the_corpus_reads_back_and_writes_again() -> None:
    rows = [
        row
        for row in vectors.driver_vectors()
        if row["group"] == "ring" and row["kind"] == "exchange" and row["request"]["opcode"] == 224
    ]
    assert len(rows) == 8, "the batch exchanges of v1.json"
    for row in rows:
        frozen = bytes.fromhex(row["request"]["payload_hex"])
        if len(frozen) == 20:
            # The deadline passed before the frame was sent: the row holds the prologue alone,
            # and a batch of no operation has no payload.
            with pytest.raises(errors.ProtocolError, match="20-byte prologue"):
                decode_ring_batch(frozen)
            continue
        request = decode_ring_batch(frozen)
        assert encode_ring_batch(request).hex() == row["request"]["payload_hex"], row["name"]
        if row["response"]["opcode"] == 223:
            reply = decode_ring_reply(bytes.fromhex(row["response"]["payload_hex"]))
            assert reply.outcome in ("ok", "partial"), row["name"]


def test_a_batch_refusal_of_the_corpus_is_refused_and_says_why() -> None:
    rows = [
        row
        for row in vectors.driver_vectors()
        if row["group"] == "ring" and row["kind"] == "refuse" and row["name"] in REFUSED
    ]
    assert len(rows) == 5, "the five batch request refusals of v1.json"
    for row in rows:
        with pytest.raises(errors.ProtocolError):
            decode_ring_batch(bytes.fromhex(row["request"]["payload_hex"]))


def test_a_batch_reply_of_the_corpus_that_says_ok_over_a_refusal_is_refused() -> None:
    row = next(
        row
        for row in vectors.driver_vectors()
        if row["name"] == "ring batch reply refused: ok over a refused answer"
    )
    with pytest.raises(errors.ProtocolError):
        decode_ring_reply(bytes.fromhex(row["response"]["payload_hex"]))


# ---- one frame and its answers ----------------------------------------------------------------


@aio
async def test_a_send_sends_one_frame_of_the_queued_operations_and_answers_each_in_queue_order(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, batch=[applying_each()]) as scene:
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        await users.upsert("ada", {"Name": "ada"})
        await users.upsert("bob", {"Name": "bob"})
        assert batch.len() == 2
        sent = await batch.send()
        assert sent.outcome == "ok"
        assert [answer.write.outcome for answer in sent.answers] == ["applied", "applied"]
        frames = scene.batches()
        assert len(frames) == 1
        assert batch_count_of(frames[0].payload) == 2


@aio
async def test_a_second_send_sends_the_same_frame_under_the_same_request_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[applying_each(), applying_each()]) as scene,
    ):
        batch = scene.client.new_batch()
        await scene.bucket.in_(batch).upsert("ada", {"Name": "Ada"})
        await batch.send()
        await batch.send()
        frames = scene.batches()
        assert len(frames) == 2
        assert frames[0].request_id == frames[1].request_id


@aio
async def test_600_operations_go_as_frames_of_255_255_and_90_each_with_its_own_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[applying_each(), applying_each(), applying_each()]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        for at in range(600):
            await users.upsert(f"u{at}", {"Name": "x"})
        sent = await batch.send()
        assert len(sent.answers) == 600
        counts = sorted(batch_count_of(seen.payload) for seen in scene.batches())
        assert counts == [90, 255, 255]
        assert len({seen.request_id for seen in scene.batches()}) == 3


@aio
async def test_a_batch_that_needs_more_than_one_frame_refuses_a_request_id_before_a_byte(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        for at in range(256):
            await users.upsert(f"u{at}", {"Name": "x"})
        with pytest.raises(errors.InvalidArgumentError) as refusal:
            await batch.send(call=CallOptions(request_id=scene.client.next_request_id()))
        assert "one frame" in refusal.value.message
        assert "255" in refusal.value.message
        assert scene.batches() == []


# ---- what a batch-bound handle refuses --------------------------------------------------------


@aio
async def test_a_read_on_a_bucket_made_with_in_is_refused_and_so_are_id_and_deadline(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        with pytest.raises(errors.InvalidArgumentError) as read:
            await users.get("ada")
        assert "writes only" in read.value.message
        with pytest.raises(errors.InvalidArgumentError) as pinned:
            await users.upsert("ada", {"Name": "Ada"}, call=CallOptions(request_id=b"x" * 16))
        assert "request_id" in pinned.value.message
        with pytest.raises(errors.InvalidArgumentError) as deadline:
            await users.upsert("ada", {"Name": "Ada"}, call=CallOptions(write_deadline_ms=100))
        assert "write_deadline_ms" in deadline.value.message
        assert batch.len() == 0
        assert scene.batches() == []


@aio
async def test_a_get_many_that_names_a_bucket_made_with_in_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        users = scene.bucket.in_(scene.client.new_batch())
        with pytest.raises(errors.InvalidArgumentError) as refusal:
            await scene.client.get_many([GetManyKey(users, "ada")])
        assert "writes only" in refusal.value.message


@aio
async def test_a_queued_pop_or_take_answers_nothing_and_its_element_comes_back_in_the_answer(
    identity: faketls.Identity,
) -> None:
    element = rawbson.document(rawbson.string_element("Item", "coffee"))
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[answering_at(1, found_answer([element]))]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        popped = await cast("Any", users).pop("ada", "Purchases")
        taken = await cast("Any", users).take("ada", "Friends", "grace")
        assert popped is None
        assert taken is None
        await users.upsert("ada", {"Name": "Ada"})
        sent = await batch.send()
        assert len(sent.answers) == 3
        assert sent.answers[0].elements == []
        assert sent.answers[0].found is False
        assert sent.answers[1].elements == [element]
        assert sent.answers[1].found is True


def test_a_plain_pop_and_take_answer_bytes_and_a_batch_bound_one_answers_none() -> None:
    assert RingBatchBucket.pop.__annotations__["return"] in ("None", type(None))
    assert RingBatchBucket.take.__annotations__["return"] in ("None", type(None))
    from hoarddb.ring import RingBucket

    assert RingBucket.pop.__annotations__["return"] == "bytes"
    assert RingBucket.take.__annotations__["return"] == "bytes"


# ---- refusals of one operation and of the whole frame -----------------------------------------


@aio
async def test_a_refused_operation_is_that_answer_alone_and_does_not_stop_the_others(
    identity: faketls.Identity,
) -> None:
    refusal = refused_answer(code_of("FIELD_TYPE"), "field Purchases is a store")
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[answering_at(1, refusal)]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        for doc_id in ("ada", "bob", "cleo"):
            await users.upsert(doc_id, {"Name": doc_id})
        sent = await batch.send()
        assert sent.outcome == "partial"
        assert sent.answers[0].error is None
        assert isinstance(sent.answers[1].error, RingError)
        assert sent.answers[1].error.message == "field Purchases is a store"
        assert sent.answers[2].error is None


@aio
async def test_schema_not_current_describes_again_and_resends_the_frame_under_its_id(
    identity: faketls.Identity,
) -> None:
    moved = refused_answer(code_of("SCHEMA_NOT_CURRENT"), "the bucket's schema moved")
    async with (
        harness(identity) as world,
        doc_scene(
            world, admin=[describing_at(2)], batch=[answering_at(0, moved), applying_each()]
        ) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        for doc_id in ("ada", "bob"):
            await users.upsert(doc_id, {"Name": doc_id})
        sent = await batch.send()
        assert sent.outcome == "ok"
        frames = scene.batches()
        assert len(frames) == 2
        assert frames[0].request_id == frames[1].request_id
        assert scene.describes() == 2


@aio
async def test_a_frame_refused_whole_with_unavailable_not_applied_is_sent_again_under_its_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            batch=[refusing_whole("UNAVAILABLE", "a copy is down", "not_applied"), applying_each()],
        ) as scene,
    ):
        batch = scene.client.new_batch()
        await scene.bucket.in_(batch).upsert("ada", {"Name": "Ada"})
        sent = await batch.send()
        assert sent.outcome == "ok"
        frames = scene.batches()
        assert len(frames) == 2
        assert frames[0].request_id == frames[1].request_id


@aio
async def test_a_frame_refused_whole_with_another_refusal_is_that_failure_and_no_answer(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world, batch=[refusing_whole("INVALID_ARGUMENT", "the batch did not decode")]
        ) as scene,
    ):
        batch = scene.client.new_batch()
        await scene.bucket.in_(batch).upsert("ada", {"Name": "Ada"})
        with pytest.raises(RingError) as refusal:
            await batch.send()
        assert refusal.value.code == "INVALID_ARGUMENT"
        assert refusal.value.message == "the batch did not decode"


# ---- the plan of a second call -----------------------------------------------------------------


@aio
async def test_an_operation_queued_after_a_send_joins_its_frame_while_it_has_room(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[applying_each(), applying_each()]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        await users.upsert("ada", {"Name": "Ada"})
        await batch.send()
        await users.upsert("bob", {"Name": "Bob"})
        sent = await batch.send()
        assert len(sent.answers) == 2
        frames = scene.batches()
        assert len(frames) == 2
        assert batch_count_of(frames[1].payload) == 2
        assert frames[1].request_id == frames[0].request_id


@aio
async def test_an_operation_queued_after_a_send_into_a_full_frame_starts_a_frame(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, batch=[applying_each(), applying_each(), applying_each()]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        for at in range(255):
            await users.upsert(f"u{at}", {"Name": "x"})
        await batch.send()
        await users.upsert("u255", {"Name": "x"})
        sent = await batch.send()
        assert len(sent.answers) == 256
        frames = scene.batches()
        assert len(frames) == 3
        assert batch_count_of(frames[1].payload) == 255
        assert batch_count_of(frames[2].payload) == 1
        assert frames[2].request_id != frames[1].request_id


@aio
async def test_a_batch_that_was_sent_refuses_another_request_id(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, batch=[applying_each()]) as scene:
        batch = scene.client.new_batch()
        await scene.bucket.in_(batch).upsert("ada", {"Name": "Ada"})
        await batch.send()
        with pytest.raises(errors.InvalidArgumentError) as refusal:
            await batch.send(call=CallOptions(request_id=scene.client.next_request_id()))
        assert "already sent under request id" in refusal.value.message


@aio
async def test_a_queued_operation_names_a_missing_field_once_after_the_header_is_learned_again(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, admin=[describing(USER_FIELDS)]) as scene,
    ):
        batch = scene.client.new_batch()
        users = scene.bucket.in_(batch)
        with pytest.raises(RingError) as refusal:
            await users.insert("ada", {"Ghost": 1})
        assert refusal.value.code == "FIELD_TYPE"
        assert "Ghost" in refusal.value.message
        assert batch.len() == 0
        assert scene.describes() == 2
        assert scene.batches() == []


# ---- routing ------------------------------------------------------------------------------------


@aio
async def test_one_frame_goes_to_each_owner_of_the_queued_documents_in_the_callers_order(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as routing:
        of_a = routing.keys_owned_by("node-a", 3)
        of_c = routing.keys_owned_by("node-c", 3)
        ids: list[str] = []
        for at in range(3):
            ids += [of_a[at], of_c[at]]
        batch = routing.client.new_batch()
        users = routing.client.bucket("app", "User").in_(batch)
        for doc_id in ids:
            await users.upsert(doc_id, {"Name": doc_id})
        sent = await batch.send()
        assert sent.outcome == "ok"
        assert len(sent.answers) == 6
        at_a = routing.batches_at("node-a")
        at_c = routing.batches_at("node-c")
        assert [seen.ids for seen in at_a] == [[hex_of(doc_id) for doc_id in of_a]]
        assert [seen.ids for seen in at_c] == [[hex_of(doc_id) for doc_id in of_c]]
        assert routing.batches_at("node-b") == []
        assert at_a[0].request_id != at_c[0].request_id


def hex_of(doc_id: str) -> str:
    from hoarddb.ring._primitives import encode_string_id

    return encode_string_id(doc_id).hex()
