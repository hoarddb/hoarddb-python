# SPDX-License-Identifier: Apache-2.0
"""The lease verbs of a RingBucket (claim, ack, release, extend) and the lease_get read, over a fake
ring node. Each verb sends the frame the frozen vector row names, compared byte for byte after the
20-byte prologue. The rest is what a caller gets back (an expired or unknown lease is an answer, not
an error), the checks that save a round trip, and the repeat rule of each verb: a claim is sent
again once after an admission refusal and never blindly, the other four until the caller's
deadline. Node's ring-lease tests, one for one."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import faketls
import rawbson
from aiokit import aio
from docscene import KEYED, Answer, answering, doc_scene, refusing
from hoarddb._core import frame
from hoarddb.errors import InvalidArgumentError
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._client import CallOptions
from hoarddb.ring._errors import RingError
from hoarddb.ring._outcome import UnknownOutcomeError
from ringserver import harness
from ringvec import load_ring_inputs
from routescene import RouteScene, route_scene

INPUTS = load_ring_inputs()
LEASE = bytes([0x5C]) * 16
ZERO_LEASE = bytes(16)
BOOK = rawbson.document(rawbson.string_element("Item", "book"))


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-lease-id"), "ring")


def row_body(name: str) -> str:
    row = next(row for row in INPUTS["rows"] if row["row"] == name)
    return str(row["payload_hex"])[40:]


def refused_with(pattern: str) -> Any:
    """``pytest.raises`` for a refusal made before a byte went out, whose text matches."""
    return pytest.raises(InvalidArgumentError, match=f"(?s){pattern}.*Nothing was sent")


def sent_ids(frames: list[frame.Frame]) -> list[bytes]:
    return [seen.request_id for seen in frames if seen.opcode == KEYED]


# ---- the frames the vectors name ---------------------------------------------------------------


@aio
async def test_claim_sends_the_frame_of_the_row_claim_and_returns_the_lease_and_its_messages(
    identity: faketls.Identity,
) -> None:
    reply = answering(
        write_outcome="applied", copies_confirmed=1, elements=[BOOK, BOOK], lease=LEASE
    )
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        lease = await scene.bucket.claim("ada", "Purchases", 2)
        assert scene.bodies()[0].hex() == row_body("ring lease: claim")
        assert lease.id == LEASE
        assert lease.elements == [BOOK, BOOK]
        assert lease.result.outcome == "applied"


@aio
async def test_ack_sends_the_frame_of_the_row_ack_and_the_answer_has_no_found_so_live_is_false(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(write_outcome="applied")]) as scene,
    ):
        change = await scene.bucket.ack("ada", "Purchases", LEASE)
        assert scene.bodies()[0].hex() == row_body("ring lease: ack")
        assert change.live is False
        assert change.result.outcome == "applied"


@aio
async def test_release_sends_the_frame_of_the_row_release_and_says_the_lease_was_live(
    identity: faketls.Identity,
) -> None:
    reply = answering(write_outcome="applied", found=True)
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        change = await scene.bucket.release("ada", "Purchases", LEASE)
        assert scene.bodies()[0].hex() == row_body("ring lease: release")
        assert change.live is True


@aio
async def test_extend_sends_the_frame_of_the_row_extend_and_says_the_lease_was_live(
    identity: faketls.Identity,
) -> None:
    reply = answering(write_outcome="applied", found=True)
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        change = await scene.bucket.extend("ada", "Purchases", LEASE, 30000)
        assert scene.bodies()[0].hex() == row_body("ring lease: extend")
        assert change.live is True


@aio
async def test_lease_get_sends_the_frame_of_the_row_lease_get_and_returns_the_messages_it_holds(
    identity: faketls.Identity,
) -> None:
    reply = answering(found=True, elements=[BOOK, BOOK], lease=LEASE)
    async with harness(identity) as world, doc_scene(world, keyed=[reply]) as scene:
        read = await scene.bucket.lease_get("ada", "Purchases", LEASE)
        assert scene.bodies()[0].hex() == row_body("ring lease: lease_get")
        assert read.found is True
        assert read.elements == [BOOK, BOOK]


# ---- what a caller gets back -------------------------------------------------------------------


@aio
async def test_a_claim_of_an_empty_store_gives_the_zero_lease_and_no_messages(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(write_outcome="applied")]) as scene,
    ):
        lease = await scene.bucket.claim("ada", "Purchases", 5)
        assert lease.id == ZERO_LEASE
        assert lease.elements == []


@aio
async def test_an_expired_or_unknown_lease_is_an_answer_and_not_an_error(
    identity: faketls.Identity,
) -> None:
    script = [
        answering(write_outcome="applied", found=False),
        answering(write_outcome="applied", found=False),
        answering(found=False),
    ]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        assert (await scene.bucket.release("ada", "Purchases", LEASE)).live is False
        assert (await scene.bucket.extend("ada", "Purchases", LEASE, 5000)).live is False
        read = await scene.bucket.lease_get("ada", "Purchases", LEASE)
        assert read.found is False
        assert read.elements == []


@aio
async def test_a_lease_the_server_refuses_outright_comes_back_as_the_servers_refusal(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[refusing("PERMISSION_DENIED", "no role")]) as scene,
    ):
        with pytest.raises(RingError) as raised:
            await scene.bucket.claim("ada", "Purchases", 1)
        assert raised.value.code == "PERMISSION_DENIED"


# ---- the checks before a byte goes out ---------------------------------------------------------


@aio
async def test_a_claim_of_fewer_than_1_or_more_than_65535_messages_or_a_fraction_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, admin=[]) as scene:
        for count in (0, -1, 65536, 1.5, float("nan"), True, "2"):
            with refused_with(r"claim asks for .*ask for 1 to 65535"):
                await scene.bucket.claim("ada", "Purchases", count)  # type: ignore[arg-type]
        assert scene.keyed() == []


@aio
async def test_an_extend_of_less_than_1000_or_more_than_3600000_milliseconds_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, admin=[]) as scene:
        for milliseconds in (0, 999, 3_600_001, 2000.5, True):
            with refused_with(r"extend asks for .*1000 to 3600000"):
                await scene.bucket.extend("ada", "Purchases", LEASE, milliseconds)  # type: ignore[arg-type]
        assert scene.keyed() == []


@aio
async def test_a_lease_id_that_is_not_16_bytes_is_refused_naming_the_claim_that_returns_one(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, admin=[]) as scene:
        bucket = scene.bucket
        calls: list[Callable[[], Awaitable[object]]] = [
            lambda: bucket.ack("ada", "Purchases", bytes(15)),
            lambda: bucket.release("ada", "Purchases", b""),
            lambda: bucket.extend("ada", "Purchases", bytes(17), 5000),
            lambda: bucket.lease_get("ada", "Purchases", bytes(8)),
            lambda: bucket.ack("ada", "Purchases", "5c" * 16),  # type: ignore[arg-type]
        ]
        for call in calls:
            with refused_with(r"lease id is 16 bytes.*claim returns"):
                await call()
        assert scene.keyed() == []


@aio
async def test_a_lease_get_of_the_zero_lease_a_claim_of_nothing_returns_is_refused(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, admin=[]) as scene:
        with refused_with(r"all zeros.*claim first"):
            await scene.bucket.lease_get("ada", "Purchases", ZERO_LEASE)
        assert scene.keyed() == []


@aio
async def test_a_lease_verb_on_a_hash_store_or_a_heap_store_field_is_refused_naming_what_fits(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, doc_scene(world, admin=[]) as scene:
        with refused_with(r"Friends is a hashStore, not a fifoStore or lifoStore.*claim leases"):
            await scene.bucket.claim("ada", "Friends", 1)
        with refused_with(r"Jobs is a heapStore, not a fifoStore or lifoStore"):
            await scene.bucket.ack("ada", "Jobs", LEASE)
        assert scene.keyed() == []


@aio
async def test_a_lease_the_caller_changes_after_the_call_does_not_change_the_frame_it_sent(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[answering(write_outcome="applied")]) as scene,
    ):
        mine = bytearray(LEASE)
        await scene.bucket.ack("ada", "Purchases", bytes(mine))
        mine[:] = bytes([1]) * 16
        assert scene.bodies()[0].hex() == row_body("ring lease: ack")


# ---- the repeat rule of each verb --------------------------------------------------------------


@aio
async def test_a_claim_refused_lease_lapsed_is_sent_again_once_under_the_same_request_id(
    identity: faketls.Identity,
) -> None:
    script = [
        refusing("LEASE_LAPSED", "electing"),
        answering(write_outcome="applied", elements=[BOOK], lease=LEASE),
    ]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        request_id = scene.client.next_request_id()
        lease = await scene.bucket.claim("ada", "Purchases", 1, CallOptions(request_id=request_id))
        assert len(lease.elements) == 1
        assert sent_ids(scene.frames) == [request_id, request_id]


@aio
async def test_a_claim_refused_lease_lapsed_twice_is_refused_to_the_caller(
    identity: faketls.Identity,
) -> None:
    script = [refusing("LEASE_LAPSED", "electing"), refusing("LEASE_LAPSED", "still electing")]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        with pytest.raises(RingError, match="still electing") as raised:
            await scene.bucket.claim("ada", "Purchases", 1)
        assert raised.value.code == "LEASE_LAPSED"
        assert len(sent_ids(scene.frames)) == 2


@aio
async def test_a_claim_refused_stopping_is_sent_again_as_often_as_the_deadline_allows(
    identity: faketls.Identity,
) -> None:
    script = [
        refusing("STOPPING", "a"),
        refusing("STOPPING", "b"),
        answering(write_outcome="applied", lease=LEASE),
    ]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        lease = await scene.bucket.claim("ada", "Purchases", 1)
        assert lease.id == LEASE
        sent = sent_ids(scene.frames)
        assert len(set(sent)) == 1, "one request id"
        assert len(sent) == 3


@aio
async def test_a_claim_refused_unavailable_with_no_outcome_word_is_not_sent_again_but_unknown(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        doc_scene(world, keyed=[refusing("UNAVAILABLE", "the owner is not synced")]) as scene,
    ):
        with pytest.raises(UnknownOutcomeError) as raised:
            await scene.bucket.claim("ada", "Purchases", 1)
        cause = raised.value.__cause__
        assert isinstance(cause, RingError) and cause.code == "UNAVAILABLE"
        assert len(sent_ids(scene.frames)) == 1


UNTIL_DEADLINE: list[tuple[str, Callable[[RingBucket, CallOptions], Awaitable[object]]]] = [
    ("ack", lambda b, call: b.ack("ada", "Purchases", LEASE, call)),
    ("release", lambda b, call: b.release("ada", "Purchases", LEASE, call)),
    ("extend", lambda b, call: b.extend("ada", "Purchases", LEASE, 5000, call)),
    ("lease_get", lambda b, call: b.lease_get("ada", "Purchases", LEASE, call)),
]


@pytest.mark.parametrize(("name", "call"), UNTIL_DEADLINE, ids=[name for name, _ in UNTIL_DEADLINE])
@aio
async def test_a_verb_refused_again_and_again_is_sent_again_under_the_same_id_until_answered(
    identity: faketls.Identity,
    name: str,
    call: Callable[[RingBucket, CallOptions], Awaitable[object]],
) -> None:
    script: list[Answer] = [
        refusing("LEASE_LAPSED", "a"),
        refusing("UNAVAILABLE", "b"),
        refusing("LEASE_LAPSED", "c"),
        answering(write_outcome="applied", found=True),
    ]
    async with harness(identity) as world, doc_scene(world, keyed=script) as scene:
        request_id = scene.client.next_request_id()
        await call(scene.bucket, CallOptions(request_id=request_id))
        assert sent_ids(scene.frames) == [request_id] * 4, name


@aio
async def test_a_refusal_that_does_not_pass_by_itself_is_returned_at_once_for_every_lease_verb(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        for name, call in UNTIL_DEADLINE:
            async with doc_scene(world, keyed=[refusing("OWNER_DOWN", "down")]) as scene:
                with pytest.raises(RingError) as raised:
                    await call(scene.bucket, CallOptions(request_id=scene.client.next_request_id()))
                assert raised.value.code == "OWNER_DOWN", name
                assert len(sent_ids(scene.frames)) == 1, name


# ---- the resend of a lost reply (C2) -----------------------------------------------------------


def close_first() -> Callable[[str, Any, Any, Any], bool]:
    """Closes the connection under the first lone keyed frame of node-c and answers the next as the
    scene's default does."""
    seen: list[bool] = []

    def on_keyed(member: str, _request: Any, _received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        seen.append(True)
        if len(seen) > 1:
            return False
        on.destroy()
        return True

    return on_keyed


async def ready(s: RouteScene) -> str:
    (doc_id,) = s.keys_owned_by("node-c", 1)
    s.client.hold_view(await s.client.topology())
    return doc_id


@pytest.mark.parametrize("name", ["claim", "ack"])
@aio
async def test_a_verb_whose_connection_ended_after_it_was_sent_is_sent_once_more_to_the_same_owner(
    identity: faketls.Identity, name: str
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=close_first()) as s:
        doc_id = await ready(s)
        request_id = s.client.next_request_id()
        bucket = s.client.bucket("app", "User")
        call = CallOptions(request_id=request_id)
        if name == "claim":
            await bucket.claim(doc_id, "Purchases", 1, call)
        else:
            await bucket.ack(doc_id, "Purchases", LEASE, call)
        assert [seen.request_id for seen in s.keyed_at("node-c")] == [request_id, request_id]


@aio
async def test_a_claim_whose_resend_is_lost_too_is_an_unknown_outcome_naming_the_request_id(
    identity: faketls.Identity,
) -> None:
    def close_always(member: str, _request: Any, _received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        on.destroy()
        return True

    async with harness(identity) as world, route_scene(world, on_keyed=close_always) as s:
        doc_id = await ready(s)
        request_id = s.client.next_request_id()
        with pytest.raises(UnknownOutcomeError) as raised:
            await s.client.bucket("app", "User").claim(
                doc_id, "Purchases", 1, CallOptions(request_id=request_id)
            )
        assert re.search(request_id.hex(), raised.value.message)
        await asyncio.sleep(0.05)
        assert len(s.keyed_at("node-c")) == 2, "two sends, never three"
