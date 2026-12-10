# SPDX-License-Identifier: Apache-2.0
"""get_fields and the expanded document read: the named scalars, the whole scalar set, the
documents a field points at, and what a missing document is. The frames are held to the corpus
rows; the rest is what the caller gets back. The Go driver's GetFields and GetExpanded
(clients/go/ring/docs.go) are the reference, and Node's ring-get-fields tests read the same way."""

from __future__ import annotations

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import answering, doc_scene
from hoarddb import errors
from hoarddb.ring._options import RingExpandSpec
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-get-fields-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


def document(name: str, text: str) -> bytes:
    return rawbson.document(rawbson.string_element(name, text))


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_get_fields_sends_the_frame_of_the_row_get_only_the_named_fields(
    identity: faketls.Identity,
) -> None:
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[stored])]) as scene,
    ):
        found = await scene.bucket.get_fields("ada", ["Name"])
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: get only the named fields (get_fields)"
        )
        assert found == stored


@aio
async def test_get_fields_sends_the_frame_of_a_row_that_names_a_store_field(
    identity: faketls.Identity,
) -> None:
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[stored])]) as scene,
    ):
        await scene.bucket.get_fields("ada", ["Friends"])
        assert scene.bodies()[0].hex() == row_body("ring keyed: get_fields names a store field")


@aio
async def test_get_expanded_sends_the_frame_of_the_row_with_expand_and_local(
    identity: faketls.Identity,
) -> None:
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[stored])]) as scene,
    ):
        await scene.bucket.get_expanded("ada", ["Author"], [RingExpandSpec(field="Author")], True)
        assert scene.bodies()[0].hex() == row_body("ring keyed: a get_fields with expand and local")


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_get_expanded_returns_the_document_and_the_expansion_and_asks_for_every_scalar(
    identity: faketls.Identity,
) -> None:
    expanded = document("Name", "Grace")
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(
            world, keyed=[answering(found=True, elements=[stored], expanded=[expanded])]
        ) as scene,
    ):
        answer = await scene.bucket.get_expanded("ada")
        request = scene.keyed()[0].read
        assert request is not None
        assert request.field_names == ["Name", "Age"]
        assert answer.document == stored
        assert answer.expanded == expanded


@aio
async def test_get_expanded_without_an_expansion_answers_no_expansion_document(
    identity: faketls.Identity,
) -> None:
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[stored])]) as scene,
    ):
        answer = await scene.bucket.get_expanded("ada", ["Name"])
        assert answer.expanded is None


@aio
async def test_a_missing_document_is_a_not_found_naming_the_bucket(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=False), answering(found=False)]) as scene,
    ):
        with pytest.raises(errors.NotFoundError) as get_fields:
            await scene.bucket.get_fields("ada", ["Name"])
        assert "ada" in get_fields.value.message
        assert "app.User" in get_fields.value.message
        with pytest.raises(errors.NotFoundError) as expanded:
            await scene.bucket.get_expanded("ada")
        assert "ada" in expanded.value.message


@aio
async def test_the_entity_handle_sends_the_same_frames_as_the_bucket(
    identity: faketls.Identity,
) -> None:
    stored = document("Name", "Ada")
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            keyed=[
                answering(found=True, elements=[stored]),
                answering(found=True, elements=[stored]),
            ],
        ) as scene,
    ):
        ada = scene.bucket.entity("ada")
        await ada.get_fields(["Name"])
        await ada.get_expanded(["Author"], [RingExpandSpec(field="Author")], True)
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: get only the named fields (get_fields)"
        )
        assert scene.bodies()[1].hex() == row_body("ring keyed: a get_fields with expand and local")


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_get_fields_takes_1_to_64_names_and_refuses_an_empty_list(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match="fields"):
            await scene.bucket.get_fields("ada", [])
        with pytest.raises(errors.InvalidArgumentError, match="fields"):
            await scene.bucket.get_fields("ada", [f"F{at}" for at in range(65)])
        assert scene.keyed() == []


@aio
async def test_get_expanded_refuses_an_empty_fields_list_and_nine_expands(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match="fields"):
            await scene.bucket.get_expanded("ada", [])
        with pytest.raises(errors.InvalidArgumentError, match="at most 8"):
            await scene.bucket.get_expanded(
                "ada", None, [RingExpandSpec(field=f"F{at}") for at in range(9)], False
            )
        assert scene.keyed() == []
