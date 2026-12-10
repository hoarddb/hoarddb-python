# SPDX-License-Identifier: Apache-2.0
"""The store verbs of a RingBucket (push, push_heap, put, inc, inc_after, pop, pop_n, take) over a
fake ring node. Each verb sends the frame the frozen vector row names, compared byte for byte
after the prologue. The rest is the checks that save a round trip (the declared type of the
field, the bounds of a key, a count and a priority) and what a caller gets back from an empty
store. Node's ring-stores tests, one for one."""

from __future__ import annotations

import re

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import USER_FIELDS, Field, answering, describing, doc_scene
from hoarddb import errors
from hoarddb.ring._errors import RingError
from hoarddb.ring._values import decimal_value
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()
TOTALS: list[Field] = [
    {"id": 1, "name": "_id_", "type": "any"},
    {"id": 2, "name": "Name", "type": "string"},
    {"id": 3, "name": "Totals", "type": "hashStore"},
]
TOTALS_BUCKET = "1f4a2c9b7de30016"


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-stores-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


def item(name: str, text: str) -> bytes:
    return rawbson.document(rawbson.string_element(name, text))


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_push_sends_the_frame_of_the_row_push(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.push("ada", "Purchases", {"Item": "book", "Qty": 1})
        assert scene.bodies()[0].hex() == row_body("ring store: push")


@aio
async def test_push_heap_sends_the_frame_of_the_row_push_to_a_heap_store(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.push_heap("ada", "Jobs", "job-1", 7, {"Task": "send", "Tries": 0})
        assert scene.bodies()[0].hex() == row_body("ring store: push to a heapStore")


@aio
async def test_put_sends_the_frame_of_the_row_put(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.put("ada", "Friends", "grace", {"Name": "Grace"})
        assert scene.bodies()[0].hex() == row_body("ring store: put")


@aio
async def test_take_sends_the_frame_of_the_row_take_and_returns_the_element(
    identity: faketls.Identity,
) -> None:
    stored = item("Name", "Grace")
    reply = answering(found=True, elements=[stored])
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        taken = await scene.bucket.take("ada", "Friends", "grace")
        assert scene.bodies()[0].hex() == row_body("ring store: take")
        assert taken == stored


@aio
async def test_pop_n_sends_the_frame_of_the_row_pop_up_to_three_elements(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering(found=True)]) as scene:
        await scene.bucket.pop_n("ada", "Friends", 3)
        assert scene.bodies()[0].hex() == row_body("ring keyed: pop up to three elements")


@aio
async def test_inc_sends_the_frame_of_the_row_inc_creates_an_element(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[answering()]) as scene,
    ):
        await scene.bucket.inc("p1", "Totals", "2026-11-05T14", {"Tax": 30, "Amount": 1})
        assert scene.bodies()[0].hex() == row_body("ring store: inc creates an element")


@aio
async def test_inc_after_sends_the_row_inc_with_return_after_and_returns_the_element(
    identity: faketls.Identity,
) -> None:
    after = rawbson.document(rawbson.element(0x10, "Amount", rawbson.int32(26)))
    reply = answering(write_outcome="applied", elements=[after])
    async with (
        harness(identity) as world,
        doc_scene(world, fields=TOTALS, bucket_id=TOTALS_BUCKET, keyed=[reply]) as scene,
    ):
        answer = await scene.bucket.inc_after(
            "p1", "Totals", "2026-11-05T14", {"Tax": 30, "Amount": 1}
        )
        assert scene.bodies()[0].hex() == row_body("ring store: inc with return after")
        assert answer.element == after
        assert answer.result.not_applied is False


@aio
async def test_pop_sends_verb_2_with_no_argument(identity: faketls.Identity) -> None:
    reply = answering(found=True, elements=[item("Item", "tea")])
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        await scene.bucket.pop("ada", "Purchases")
        write = scene.keyed()[0].write
        assert write is not None and write.fields is not None
        entry = write.fields[0]
        assert entry.verb == 2
        assert entry.field_id == 5
        assert not entry.value


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_pop_n_returns_the_elements_in_order_and_an_empty_store_gives_an_empty_list(
    identity: faketls.Identity,
) -> None:
    first, second = item("Item", "a"), item("Item", "b")
    script = [answering(elements=[first, second]), answering(found=False)]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        assert await scene.bucket.pop_n("ada", "Purchases", 2) == [first, second]
        assert await scene.bucket.pop_n("ada", "Purchases", 2) == []


@aio
async def test_a_pop_or_take_that_finds_nothing_is_not_found_naming_field_and_document(
    identity: faketls.Identity,
) -> None:
    script = [answering(found=False), answering(found=False)]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        with pytest.raises(errors.NotFoundError, match=r'pop.*Purchases.*"ada"'):
            await scene.bucket.pop("ada", "Purchases")
        with pytest.raises(errors.NotFoundError, match="take"):
            await scene.bucket.take("ada", "Friends", "zed")


@aio
async def test_a_verb_on_a_field_the_bucket_does_not_declare_learns_the_header_once(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, admin=[describing(USER_FIELDS)]) as scene,
    ):
        with pytest.raises(RingError, match=r"Ghost.*Purchases") as refused:
            await scene.bucket.push("ada", "Ghost", {"a": 1})
    assert refused.value.code == "FIELD_TYPE"
    assert scene.keyed() == []
    assert scene.describes() == 2


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_a_push_to_a_heap_store_names_push_heap_and_a_push_heap_to_a_fifo_names_push(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(
            errors.InvalidArgumentError, match=r"(?s)Jobs is a heapStore.*push_heap"
        ):
            await scene.bucket.push("ada", "Jobs", {"a": 1})
        with pytest.raises(
            errors.InvalidArgumentError, match=r"(?is)Purchases is a fifoStore.*Use push"
        ):
            await scene.bucket.push_heap("ada", "Purchases", "e", 1, {"a": 1})
        assert scene.keyed() == []


@aio
async def test_a_verb_on_a_scalar_field_is_refused_saying_it_is_not_a_store(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match=r"(?s)Name.*string.*not a store"):
            await scene.bucket.push("ada", "Name", {"a": 1})
        assert scene.keyed() == []


@aio
async def test_pop_n_takes_1_to_100(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        for count in (0, 101, 1.5):
            with pytest.raises(errors.InvalidArgumentError, match="1 to 100"):
                await scene.bucket.pop_n("ada", "Purchases", count)  # type: ignore[arg-type]
        assert scene.keyed() == []


@aio
async def test_a_key_is_1_to_1024_bytes_and_an_entry_id_too(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        bucket = scene.bucket
        with pytest.raises(errors.InvalidArgumentError, match=r"(?s)key.*1 to 1024"):
            await bucket.put("ada", "Friends", "", {"a": 1})
        with pytest.raises(errors.InvalidArgumentError, match=r"(?s)key.*1 to 1024"):
            await bucket.take("ada", "Friends", "k" * 1025)
        with pytest.raises(errors.InvalidArgumentError, match=r"(?s)entry id.*1 to 1024"):
            await bucket.push_heap("ada", "Jobs", "", 1, {"a": 1})
        assert scene.keyed() == []


@aio
async def test_a_heap_priority_is_an_int64_and_not_the_lowest_one(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        for priority in (-(2**63), 2**63, 1.5, True):
            with pytest.raises(errors.InvalidArgumentError, match="priority"):
                await scene.bucket.push_heap("ada", "Jobs", "e", priority, {"a": 1})  # type: ignore[arg-type]
        assert scene.keyed() == []


@aio
async def test_an_element_is_a_document_a_mapping_or_the_bytes_of_one_and_nothing_else(
    identity: faketls.Identity,
) -> None:
    raw = item("Item", "tea")
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        bucket = scene.bucket
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)element.*document"):
            await bucket.push("ada", "Purchases", 7)
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)element.*document"):
            await bucket.push("ada", "Purchases", [1, 2])
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)element.*BSON document"):
            await bucket.push("ada", "Purchases", b"\x01\x02\x03")
        assert scene.keyed() == []
        await bucket.push("ada", "Purchases", raw)
        write = scene.keyed()[0].write
        assert write is not None and write.fields is not None
        assert raw in (write.fields[0].value or b""), "the raw document is the element"


@aio
async def test_inc_takes_numbers_a_text_or_decimal_amount_is_refused_and_nothing_is_sent(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        bucket = scene.bucket
        with pytest.raises(errors.InvalidArgumentError, match=re.escape("d.14.t")):
            await bucket.inc("ada", "Friends", "k", {"d.14.t": "three"})
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)decimal.*integer minor units"):
            await bucket.inc("ada", "Friends", "k", {"n": decimal_value("1.5")})
        with pytest.raises(errors.InvalidArgumentError, match=r"(?i)at least one"):
            await bucket.inc("ada", "Friends", "k", {})
        assert scene.keyed() == []


@aio
async def test_inc_sorts_its_paths_and_types_each_amount_by_what_it_holds(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.inc("ada", "Friends", "k", {"b": 2**40, "c": 0.5, "a": -3})
        write = scene.keyed()[0].write
        assert write is not None and write.fields is not None
        text = (write.fields[0].value or b"").hex()

        def at(name: str) -> int:
            return text.index(f"{name}\0".encode().hex())

        assert at("a") < at("b") < at("c"), "a, b, c in that order"
        assert text[at("a") - 2 : at("a")] == "10", "a is an Int32"
        assert text[at("b") - 2 : at("b")] == "12", "b is an Int64"
        assert text[at("c") - 2 : at("c")] == "01", "c is a double"
