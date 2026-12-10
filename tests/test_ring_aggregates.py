# SPDX-License-Identifier: Apache-2.0
"""The maintained aggregates of a store field: sum, sum_by, count_by and describe_store. Each
sends the aggregate read of its corpus row, and a reply with no aggregate document is refused
naming the field. The Go driver's aggregate.go is the reference, and Node's ring-aggregates tests
read the same way."""

from __future__ import annotations

import struct

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import answering, describing, doc_scene
from hoarddb import errors
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()
TOTALS = [
    {"id": 1, "name": "_id_", "type": "any"},
    {"id": 2, "name": "Name", "type": "string"},
    {"id": 3, "name": "Totals", "type": "hashStore"},
]
TOTALS_BUCKET = "1f4a2c9b7de30016"
SUM_DOCUMENT = rawbson.document(
    rawbson.element(0x12, "sum", (175).to_bytes(8, "little", signed=True))
)
VALUES_DOCUMENT = rawbson.document(
    rawbson.element(0x04, "values", rawbson.document(rawbson.string_element("by", "EUR")))
)


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-aggregates-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_sum_sends_the_frame_of_the_row_sum_and_reads_its_frozen_reply(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering(aggregate=SUM_DOCUMENT)]
        ) as scene,
    ):
        assert await scene.bucket.sum("p1", "Totals", "Amount") == 175
        assert scene.bodies()[0].hex() == row_body("ring store: sum")


@aio
async def test_a_sum_after_a_double_answers_that_double(identity: faketls.Identity) -> None:
    as_double = rawbson.document(rawbson.element(0x01, "sum", struct.pack("<d", 2.5)))
    async with (
        harness(identity) as world,
        doc_scene(
            world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering(aggregate=as_double)]
        ) as scene,
    ):
        assert await scene.bucket.sum("p1", "Totals", "Amount") == 2.5


@aio
async def test_a_sum_answer_with_no_number_is_refused_naming_the_field(
    identity: faketls.Identity,
) -> None:
    no_sum = rawbson.document(rawbson.string_element("note", "none"))
    async with (
        harness(identity) as world,
        doc_scene(
            world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering(aggregate=no_sum)]
        ) as scene,
    ):
        with pytest.raises(Exception, match="sum") as refusal:
            await scene.bucket.sum("p1", "Totals", "Amount")
        assert "Totals" in refusal.value.args[0]


@aio
async def test_sum_by_sends_the_frame_of_the_row_sum_by(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            fields=TOTALS,
            bucket_id=TOTALS_BUCKET,
            keyed=[answering(aggregate=VALUES_DOCUMENT)],
        ) as scene,
    ):
        await scene.bucket.sum_by("p1", "Totals", "Amount", "Currency", 100)
        assert scene.bodies()[0].hex() == row_body("ring store: sum by")


@aio
async def test_count_by_sends_the_frame_of_the_row_count_by(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            fields=TOTALS,
            bucket_id=TOTALS_BUCKET,
            keyed=[answering(aggregate=VALUES_DOCUMENT)],
        ) as scene,
    ):
        await scene.bucket.count_by("p1", "Totals", "Category")
        assert scene.bodies()[0].hex() == row_body("ring store: count by")


@aio
async def test_describe_store_sends_the_frame_of_the_row_describe_aggregates(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering(aggregate=SUM_DOCUMENT)]
        ) as scene,
    ):
        described = await scene.bucket.describe_store("p1", "Totals")
        assert scene.bodies()[0].hex() == row_body("ring store: describe aggregates")
        assert described == SUM_DOCUMENT


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_a_by_page_carries_its_document_the_cursor_and_whether_more_follow(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            fields=TOTALS,
            bucket_id=TOTALS_BUCKET,
            keyed=[answering(aggregate=VALUES_DOCUMENT, more=True, cursor=b"\x01\x02")],
        ) as scene,
    ):
        page = await scene.bucket.count_by("p1", "Totals", "Category")
        assert page.document == VALUES_DOCUMENT
        assert page.more is True
        assert page.cursor == b"\x01\x02"


@aio
async def test_the_store_handle_sends_the_same_frames_as_the_bucket(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            fields=TOTALS,
            bucket_id=TOTALS_BUCKET,
            keyed=[
                answering(aggregate=SUM_DOCUMENT),
                answering(aggregate=VALUES_DOCUMENT),
                answering(aggregate=VALUES_DOCUMENT),
                answering(aggregate=SUM_DOCUMENT),
            ],
        ) as scene,
    ):
        totals = scene.bucket.field("p1", "Totals")
        await totals.sum("Amount")
        await totals.sum_by("Amount", "Currency", 100)
        await totals.count_by("Category")
        await totals.describe()
        assert scene.bodies()[0].hex() == row_body("ring store: sum")
        assert scene.bodies()[1].hex() == row_body("ring store: sum by")
        assert scene.bodies()[2].hex() == row_body("ring store: count by")
        assert scene.bodies()[3].hex() == row_body("ring store: describe aggregates")


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_an_aggregate_page_is_a_limit_of_0_to_10000(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, fields=TOTALS, bucket_id=TOTALS_BUCKET) as scene,
    ):
        with pytest.raises(errors.InvalidArgumentError, match="limit"):
            await scene.bucket.count_by("p1", "Totals", "Category", -1)
        with pytest.raises(errors.InvalidArgumentError, match="10000"):
            await scene.bucket.count_by("p1", "Totals", "Category", 10_001)
        with pytest.raises(errors.InvalidArgumentError, match="limit"):
            await scene.bucket.count_by("p1", "Totals", "Category", 1.5)  # type: ignore[arg-type]
        assert scene.keyed() == []


@aio
async def test_an_aggregate_read_of_an_undeclared_field_is_refused_naming_the_stores(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(
            world, fields=TOTALS, bucket_id=TOTALS_BUCKET, admin=[describing(TOTALS, TOTALS_BUCKET)]
        ) as scene,
    ):
        with pytest.raises(Exception, match="Ghost") as refusal:
            await scene.bucket.count_by("p1", "Ghost", "Category")
        assert "Totals" in refusal.value.args[0]
        assert scene.describes() == 2


@aio
async def test_a_reply_with_no_aggregate_document_is_refused_naming_the_field(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering()]) as scene,
    ):
        with pytest.raises(Exception, match=r"aggregate|document"):
            await scene.bucket.count_by("p1", "Totals", "Category")
