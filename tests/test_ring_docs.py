# SPDX-License-Identifier: Apache-2.0
"""The document methods of a RingBucket (insert, get, update, upsert, delete) over a fake ring
node. Each method must send the frame the frozen vector row names: the test compares the bytes of
the body (the prologue is the client's and holds the view's epoch, so it is left out) with the
row's payload. The rest is what a caller sees: the write's answer, a missing document, and a
request the client refuses before a byte goes out. Node's ring-docs tests; an insert or upsert
cannot be given a guard or a return here, because their signatures have no such argument."""

from __future__ import annotations

from typing import Any

import pytest

import faketls
from aiokit import aio
from docscene import (
    USER_FIELDS,
    Field,
    answering,
    describing,
    doc_scene,
    refusing,
)
from hoarddb import errors
from hoarddb.ring._client import CallOptions
from hoarddb.ring._docs import RingUpdate
from hoarddb.ring._errors import RingError
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-docs-id"), "ring")


def row_of(name: str) -> dict[str, object]:
    return next(row for row in INPUTS["rows"] if row["row"] == name)


def row_body(name: str) -> str:
    """The payload of a vector row after the 20-byte prologue, as hex."""
    payload = row_of(name)["payload_hex"]
    assert isinstance(payload, str)
    return payload[40:]


STORED = bytes([5, 0, 0, 0, 0])


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_insert_sends_the_frame_of_the_row_insert_one_document(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        result = await scene.bucket.insert("ada", {"Name": "Ada"})
        assert scene.bodies()[0].hex() == row_body("ring keyed: insert one document")
        assert result.not_applied is False


@aio
async def test_upsert_sends_the_frame_of_the_row_upsert(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.upsert("ada", {"Name": "Ada"})
        assert scene.bodies()[0].hex() == row_body("ring keyed: upsert")


@aio
async def test_delete_sends_the_frame_of_the_row_delete(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.delete("ada")
        assert scene.bodies()[0].hex() == row_body("ring keyed: delete")


@aio
async def test_get_sends_the_frame_of_the_row_get_one_document_and_returns_the_document(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[STORED])]) as scene,
    ):
        document = await scene.bucket.get("ada")
        assert scene.bodies()[0].hex() == row_body("ring keyed: get one document")
        assert document == STORED


@aio
async def test_an_update_with_a_guard_and_return_after_sends_the_row_update_guard_applied(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(write_outcome="applied", document=STORED)]) as scene,
    ):
        result = await scene.bucket.update(
            "ada",
            RingUpdate(set={"Name": "shipped"}),
            guard={"Name": "processing"},
            return_="after",
        )
        assert scene.bodies()[0].hex() == row_body("ring update guard applied")
        assert result.document == STORED


@aio
async def test_a_delete_with_return_before_carries_the_return_bits_and_nothing_else(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.delete("ada", return_="before")
        write = scene.keyed()[0].write
        assert write is not None
        assert write.klass == 4
        assert write.return_mode == 2


OPERATOR_FIELDS: list[Field] = [
    {"id": 1, "name": "_id_", "type": "any"},
    {"id": 2, "name": "Gone", "type": "any"},
    {"id": 3, "name": "Count", "type": "int"},
    {"id": 4, "name": "Factor", "type": "int"},
    {"id": 5, "name": "Tags", "type": "array"},
    {"id": 6, "name": "Seen", "type": "array"},
    {"id": 7, "name": "Low", "type": "int"},
    {"id": 8, "name": "High", "type": "int"},
    {"id": 9, "name": "Old", "type": "any"},
    {"id": 10, "name": "Status", "type": "string"},
]


@aio
async def test_every_operator_of_an_update_carries_its_code_and_field_in_field_id_order(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, fields=OPERATOR_FIELDS, keyed=[answering()]) as scene,
    ):
        await scene.bucket.update(
            "ada",
            RingUpdate(
                set={"Status": "shipped"},
                unset=["Gone"],
                inc={"Count": 2},
                mul={"Factor": 3},
                push={"Tags": "c"},
                add_to_set={"Seen": "d"},
                min={"Low": 1},
                max={"High": 9},
                rename={"Old": "Status"},
            ),
        )
        expected: Any = row_of("ring update: every operator code")["input"]
        wanted: list[dict[str, Any]] = expected["write"]["fields"]
        sent = scene.keyed()[0].write
        assert sent is not None
        assert sent.fields is not None
        assert [(f.field_id, f.update_op) for f in sent.fields] == [
            (f["id"], f["op"]) for f in wanted
        ]

        def value_of(field_id: int) -> str:
            entry = next(f for f in sent.fields or [] if f.field_id == field_id)
            return (entry.value or b"").hex()

        # An unset carries no operand, and its vector row has no value_hex to compare to.
        for field_id in (2, 3, 4, 7, 8, 9, 10):
            want = next(f for f in wanted if f["id"] == field_id).get("value_hex", "")
            assert value_of(field_id) == want, f"field {field_id}"
        assert value_of(5)[:2] == "02", "a push of a string is a typed string, not an array"
        assert value_of(6)[:2] == "02", "an addToSet of a string is a typed string, not an array"


@aio
async def test_a_guard_of_two_fields_is_sent_in_field_id_order_whatever_order_it_was_written(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.update(
            "ada", RingUpdate(set={"Name": "x"}), guard={"Age": 3, "Name": "y"}
        )
        write = scene.keyed()[0].write
        assert write is not None and write.guard is not None
        assert [term.field_id for term in write.guard] == [2, 3]


@aio
async def test_the_declared_type_decides_the_width_int32_when_it_fits_and_int64_when_not(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(), answering()]) as scene,
    ):
        await scene.bucket.insert("a", {"Age": 7})
        await scene.bucket.insert("b", {"Age": 2**40})
        small, large = (
            (request.write.fields or [])[0].value for request in scene.keyed() if request.write
        )
        assert small is not None and large is not None
        assert small[0] == 0x10
        assert large[0] == 0x12


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_a_write_answer_carries_outcome_copies_position_and_the_dedupe_flag(
    identity: faketls.Identity,
) -> None:
    reply = answering(
        write_outcome="applied_degraded",
        copies_confirmed=1,
        position="4:17",
        deduped=True,
    )
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        result = await scene.bucket.insert("ada", {"Name": "Ada"})
        assert result.outcome == "applied_degraded"
        assert result.copies == 1
        assert result.position == "4:17"
        assert result.deduped is True
        assert result.not_applied is False
        assert result.document_truncated is False


@aio
async def test_a_write_held_back_by_its_guard_is_not_applied_and_says_which_field(
    identity: faketls.Identity,
) -> None:
    held = answering(write_outcome="not_applied", reason="guard_failed", guard_field="Name")
    async with harness(identity) as world, doc_scene(world, keyed=[held]) as scene:
        result = await scene.bucket.update(
            "ada", RingUpdate(set={"Name": "x"}), guard={"Name": "y"}
        )
        assert result.not_applied is True
        assert result.reason == "guard_failed"
        assert result.guard_field == "Name"


@aio
async def test_a_get_of_a_document_that_is_not_there_is_not_found_naming_document_and_bucket(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=False)]) as scene,
    ):
        with pytest.raises(errors.NotFoundError, match=r'"ghost".*app\.User') as missing:
            await scene.bucket.get("ghost")
    assert missing.value.operation == "get"


@aio
async def test_a_get_answered_found_with_no_document_is_not_read_as_a_document(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True)]) as scene,
    ):
        with pytest.raises(errors.NotFoundError):
            await scene.bucket.get("ada")


@aio
async def test_a_request_id_the_caller_names_is_the_one_the_frame_carries(
    identity: faketls.Identity,
) -> None:
    request_id = bytes(range(1, 17))
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.insert("ada", {"Name": "Ada"}, CallOptions(request_id=request_id))
        assert scene.frames[1].request_id == request_id


@aio
async def test_a_refusal_from_the_node_comes_back_as_a_ring_error(
    identity: faketls.Identity,
) -> None:
    refusal = refusing("DOCUMENT_EXISTS", 'document "ada" exists')
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[refusal]) as scene,
    ):
        with pytest.raises(RingError) as refused:
            await scene.bucket.insert("ada", {"Name": "Ada"})
    assert refused.value.code == "DOCUMENT_EXISTS"


# ---- refused before a byte goes out ------------------------------------------------------------


@aio
async def test_a_field_the_bucket_does_not_declare_is_refused_after_one_header_refresh(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, admin=[describing(USER_FIELDS)]) as scene,
    ):
        with pytest.raises(RingError, match=r"Ghost.*Name") as refused:
            await scene.bucket.insert("ada", {"Ghost": 1})
    assert refused.value.code == "FIELD_TYPE"
    assert scene.keyed() == [], "nothing was sent"
    assert scene.describes() == 2, "the header was learned, then learned again once"


@aio
async def test_a_store_field_in_a_document_is_refused_naming_the_store_methods(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world) as scene,
    ):
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)fifoStore.*push"):
            await scene.bucket.insert("ada", {"Purchases": []})
    assert scene.keyed() == []


@aio
async def test_a_delete_cannot_return_after_and_nothing_is_sent(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world) as scene,
    ):
        with pytest.raises(errors.InvalidArgumentError, match=r"(?i)delete.*after"):
            await scene.bucket.delete("ada", return_="after")
    assert scene.keyed() == []


@aio
async def test_a_return_that_is_neither_after_nor_before_is_refused(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world) as scene,
    ):
        with pytest.raises(errors.InvalidArgumentError, match=r'return_ is "after" or "before"'):
            await scene.bucket.delete("ada", return_="later")  # type: ignore[arg-type]
    assert scene.keyed() == []


@aio
async def test_an_update_that_names_a_field_twice_a_store_or_a_bad_rename_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        bucket = scene.bucket
        refusals = [
            (RingUpdate(set={"Name": "a"}, unset=["Name"]), "two operations"),
            (RingUpdate(set={"Purchases": 1}), r"(?is)store.*push, put, pop or take"),
            (RingUpdate(rename={"Name": "Nope"}), r"(?is)rename.*Nope.*not a declared field"),
            (RingUpdate(rename={"Name": 7}), r"(?is)rename.*string"),  # type: ignore[dict-item]
        ]
        for change, pattern in refusals:
            with pytest.raises(errors.InvalidArgumentError, match=pattern):
                await bucket.update("ada", change)
        assert scene.keyed() == []


@aio
async def test_a_value_the_declared_type_cannot_hold_is_refused_naming_the_field(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match="Name"):
            await scene.bucket.insert("ada", {"Name": 7})
        with pytest.raises(errors.InvalidArgumentError, match="Age"):
            await scene.bucket.update("ada", RingUpdate(inc={"Age": "one"}))
        assert scene.keyed() == []


@aio
async def test_a_push_operand_with_a_modifier_is_refused_by_name(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, fields=OPERATOR_FIELDS) as scene:
        with pytest.raises(errors.InvalidArgumentError, match=r"\$each"):
            await scene.bucket.update("ada", RingUpdate(push={"Tags": {"$each": [1, 2]}}))
        assert scene.keyed() == []


@aio
async def test_a_guard_that_names_a_store_is_refused(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match=r"(?is)guard.*Purchases.*store"):
            await scene.bucket.update("ada", RingUpdate(set={"Name": "a"}), guard={"Purchases": 1})
        assert scene.keyed() == []


@aio
async def test_a_guard_that_names_the_id_learns_the_header_once_then_names_the_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, admin=[describing(USER_FIELDS)]) as scene,
    ):
        with pytest.raises(RingError, match="_id_") as refused:
            await scene.bucket.update("ada", RingUpdate(set={"Name": "a"}), guard={"_id_": "x"})
    assert refused.value.code == "FIELD_TYPE"
    assert scene.keyed() == []


@aio
async def test_an_id_that_is_not_text_is_refused(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError):
            await scene.bucket.get(7)  # type: ignore[arg-type]
        assert scene.keyed() == []
