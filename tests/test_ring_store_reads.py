# SPDX-License-Identifier: Apache-2.0
"""The reads of one store field: peek, peek_keyed, store_get, store_list, store_list_expanded and
store_count. Each sends the frame its corpus row names; a page carries the keys, the heap
priorities, the cursor and the side that served an expanded page. The Go driver's stores.go is the
reference, and Node's ring-store-reads tests read the same way."""

from __future__ import annotations

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import answering, describing, doc_scene
from hoarddb import errors
from hoarddb.ring._errors import RingError
from hoarddb.ring._keyed import RingRead
from hoarddb.ring._options import RingExpandSpec
from ringserver import harness
from ringvec import load_ring_inputs

INPUTS = load_ring_inputs()


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-store-reads-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


def document(name: str, text: str) -> bytes:
    return rawbson.document(rawbson.string_element(name, text))


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_store_get_sends_the_frame_of_the_row_read_one_element_by_key(
    identity: faketls.Identity,
) -> None:
    stored = document("Since", "2024")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=True, elements=[stored])]) as scene,
    ):
        found = await scene.bucket.store_get("ada", "Friends", "grace")
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: read one element by key (store_get)"
        )
        assert found == stored


@aio
async def test_store_list_sends_the_frame_of_the_row_a_hash_store_page_carries_the_keys(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.store_list("ada", "Friends", 2)
        assert scene.bodies()[0].hex() == row_body("ring keyed: a hashStore page carries the keys")


@aio
async def test_peek_keyed_sends_the_frame_of_the_row_a_heap_peek(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        await scene.bucket.peek_keyed("ada", "Friends", 2)
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: a heapStore peek carries entry ids and priorities"
        )


@aio
async def test_store_count_sends_the_frame_of_the_row_store_count(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(count=3)]) as scene,
    ):
        assert await scene.bucket.store_count("ada", "Purchases") == 3
        assert scene.bodies()[0].hex() == row_body("ring store: store count")


@aio
async def test_store_list_expanded_sends_the_frame_of_the_row_a_hash_page_with_expand(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        expand = [RingExpandSpec(bucket="User", fields=["Name"])]
        await scene.bucket.store_list_expanded("ada", "Friends", 2, None, expand, False)
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: a hashStore page with expand (0x83 trailer)"
        )


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_a_page_carries_its_elements_keys_priorities_cursor_and_more(
    identity: faketls.Identity,
) -> None:
    first = document("Item", "coffee")
    second = document("Item", "tea")
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            keyed=[
                answering(
                    elements=[first, second],
                    keys=["grace", "alan"],
                    priorities=[7, 3],
                    more=True,
                    cursor=b"\xca\xfe",
                )
            ],
        ) as scene,
    ):
        page = await scene.bucket.store_list("ada", "Friends", 2)
        assert page.elements == [first, second]
        assert page.keys == ["grace", "alan"]
        assert page.priorities == [7, 3]
        assert page.more is True
        assert page.cursor == b"\xca\xfe"


@aio
async def test_an_expanded_page_says_which_side_answered_and_carries_each_row(
    identity: faketls.Identity,
) -> None:
    expanded = document("Name", "Grace")
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(expanded=[expanded], served_from="local")]) as scene,
    ):
        page = await scene.bucket.store_list_expanded(
            "ada", "Friends", 0, None, [RingExpandSpec()], True
        )
        assert page.expanded == [expanded]
        assert page.served == "local"


@aio
async def test_a_store_list_of_no_elements_has_empty_lists_and_no_cursor(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        page = await scene.bucket.store_list("ada", "Purchases")
        assert page.elements == []
        assert page.keys == []
        assert page.more is False
        assert page.cursor is None


@aio
async def test_a_store_get_of_a_key_that_is_not_there_is_a_not_found_naming_field_and_key(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(found=False)]) as scene,
    ):
        with pytest.raises(errors.NotFoundError) as refusal:
            await scene.bucket.store_get("ada", "Friends", "zed")
        assert "Friends" in refusal.value.message
        assert '"zed"' in refusal.value.message
        assert "store_list" in refusal.value.message


@aio
async def test_a_store_count_answer_without_a_count_is_refused(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world, keyed=[answering()]) as scene:
        with pytest.raises(Exception, match="without a count"):
            await scene.bucket.store_count("ada", "Purchases")


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_a_peek_count_is_1_to_100_and_a_store_list_limit_1_to_1000_with_100_default(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(), answering()]) as scene,
    ):
        with pytest.raises(errors.InvalidArgumentError, match="1 to 100"):
            await scene.bucket.peek_keyed("ada", "Friends", 0)
        with pytest.raises(errors.InvalidArgumentError, match="1 to 100"):
            await scene.bucket.peek_keyed("ada", "Friends", 101)
        with pytest.raises(errors.InvalidArgumentError, match=r"to 1000"):
            await scene.bucket.store_list("ada", "Friends", 1001)
        with pytest.raises(errors.InvalidArgumentError, match=r"to 1000"):
            await scene.bucket.store_list("ada", "Friends", 1.5)  # type: ignore[arg-type]
        assert scene.bodies() == []
        await scene.bucket.store_list("ada", "Friends")
        first = scene.keyed()[0].read
        assert isinstance(first, RingRead)
        assert first.limit == 100
        await scene.bucket.store_list("ada", "Friends", 0)
        second = scene.keyed()[1].read
        assert isinstance(second, RingRead)
        assert second.limit == 100


@aio
async def test_a_store_get_key_is_1_to_1024_bytes_of_text(identity: faketls.Identity) -> None:
    async with harness(identity) as world, doc_scene(world) as scene:
        with pytest.raises(errors.InvalidArgumentError, match="1 to 1024"):
            await scene.bucket.store_get("ada", "Friends", "")
        with pytest.raises(errors.InvalidArgumentError, match="1 to 1024"):
            await scene.bucket.store_get("ada", "Friends", "k" * 1025)
        assert scene.keyed() == []


@aio
async def test_a_store_read_of_a_field_the_bucket_does_not_declare_is_refused_once(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, admin=[describing([])]) as scene,
    ):
        # The second describe carries the same header, so the name is wrong, not stale.
        scene_admin = scene
        assert scene_admin is not None
        with pytest.raises(RingError) as refusal:
            await scene.bucket.store_count("ada", "Ghost")
        assert refusal.value.code == "FIELD_TYPE"
        assert "Ghost" in refusal.value.message
        assert scene.describes() == 2


# ---- the store handle --------------------------------------------------------------------------


@aio
async def test_the_store_handle_sends_the_same_frames_as_the_bucket(
    identity: faketls.Identity,
) -> None:
    stored = document("Since", "2024")
    async with (
        harness(identity) as world,
        doc_scene(
            world,
            keyed=[
                answering(found=True, elements=[stored]),
                answering(),
                answering(),
                answering(count=1),
                answering(),
            ],
        ) as scene,
    ):
        friends = scene.bucket.field("ada", "Friends")
        await friends.get("grace")
        await friends.list(2)
        await friends.peek_keyed(2)
        await scene.bucket.field("ada", "Purchases").count()
        await friends.list_expanded(
            2, None, [RingExpandSpec(bucket="User", fields=["Name"])], False
        )
        assert scene.bodies()[0].hex() == row_body(
            "ring keyed: read one element by key (store_get)"
        )
        assert scene.bodies()[1].hex() == row_body("ring keyed: a hashStore page carries the keys")
        assert scene.bodies()[2].hex() == row_body(
            "ring keyed: a heapStore peek carries entry ids and priorities"
        )
        assert scene.bodies()[3].hex() == row_body("ring store: store count")
        assert scene.bodies()[4].hex() == row_body(
            "ring keyed: a hashStore page with expand (0x83 trailer)"
        )
