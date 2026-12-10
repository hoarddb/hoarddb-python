# SPDX-License-Identifier: Apache-2.0
"""Owner routing (unit 11): the client holds a view of the cluster, fetched when a call first needs
it; a get-many sends one frame per owner (the keys sent as local are covered by copy holders); a
lone keyed call, a read or a write, goes to the owner; a member the client cannot use is skipped
for the next of the first RF names, then the dialled node; and a member the trust policy refuses is
never sent a byte. What a call sends a second time is held to the K1 and K2 tables of GAP-48: a
read goes again after a failed send, a write goes again only when no byte of it left, and a write
that may have been read is never sent again here except by the C2 rule (the one resend of a lone
write of unknown outcome, under the same id, to the same node: test_ring_retries.py). Node's
ring-routing tests, one for one."""

from __future__ import annotations

import asyncio
import warnings
from collections.abc import Callable
from typing import Any

import pytest

import faketls
import rawbson
from aiokit import aio
from hoarddb import errors
from hoarddb._core import opcodes
from hoarddb.ring._constants import CODES
from hoarddb.ring._errors import NotOwnerError
from hoarddb.ring._get_many import GetManyFound
from hoarddb.ring._get_many_call import GetManyKey
from hoarddb.ring._outcome import UnknownOutcomeError, declared_unknown_outcome
from ringserver import harness, until
from routescene import RouteScene, SeenGetMany, document_id, hex_of, route_scene


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("routing-id"), "ring")


@pytest.fixture(scope="module")
def stranger(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("routing-stranger"), "stranger")


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def refuse(code: str, message: str) -> Callable[[bytes, Any], None]:
    payload = rawbson.document(
        rawbson.element(0x10, "code", rawbson.int32(code_of(code))),
        rawbson.string_element("message", message),
    )
    return lambda request_id, on: on.reply(opcodes.ERROR, request_id, payload)


def logins_at(s: RouteScene, member: str) -> int:
    return s.cluster.by_id(member).ring.logins.count


def read_ids(seen: SeenGetMany) -> list[str]:
    return [read.encoded_id.hex() for read in seen.request.reads]


def all_found(results: list[Any]) -> bool:
    return all(isinstance(result, GetManyFound) for result in results)


def no_topology(_member: str, received: Any, on: Any) -> bool:
    refuse("INVALID_ARGUMENT", "no topology today")(received.request_id, on)
    return True


def kill_node_c(member: str, _request: Any, _received: Any, on: Any) -> bool:
    if member != "node-c":
        return False
    on.destroy()
    return True


async def holding(s: RouteScene) -> None:
    s.client.hold_view(await s.client.topology())


# ---- the held view ---------------------------------------------------------------------------


@aio
async def test_the_view_is_fetched_by_the_first_get_many_of_2_keys_once_and_dials_no_extra(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        assert s.client.view is None, "a client holds no view until a call routes"
        ids = [*s.keys_owned_by("node-a", 5), *s.keys_owned_by("node-c", 5)]
        await s.client.bucket("app", "User").get_many(ids)
        assert s.topology_requests() == 1
        assert s.client.view is not None, "the view is held"
        await s.client.bucket("app", "User").get_many(ids)
        assert s.topology_requests() == 1, "the second call uses the view held"
        assert logins_at(s, "node-b") == 0, "node-b owns none of the keys and was not dialled"


@aio
async def test_the_dialled_address_shares_its_members_pool(identity: faketls.Identity) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        await s.client.bucket("app", "User").get_many(s.keys_owned_by("node-a", 3))
        assert s.client.view is not None
        assert s.client.view.pools["node-a"] is s.client.home_pool


@aio
async def test_a_get_many_of_one_key_fetches_no_topology_and_opens_no_other_connection(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await s.client.bucket("app", "User").get_many([doc_id])
        assert s.topology_requests() == 0
        assert logins_at(s, "node-c") == 0
        assert len(s.get_many_at("node-a")) == 1
        assert s.client.background.started is False, "a client that never routes starts no work"


@aio
async def test_a_view_fetch_that_fails_is_not_tried_again_and_calls_go_to_the_dialled_node(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_topology=no_topology) as s:
        ids = [*s.keys_owned_by("node-a", 4), *s.keys_owned_by("node-c", 4)]
        first = await s.client.bucket("app", "User").get_many(ids)
        second = await s.client.bucket("app", "User").get_many(ids)
        assert all_found([*first, *second])
        assert s.topology_requests() == 1, "one request for two calls"
        assert len(s.get_many_at("node-a")) == 2, "each call was one frame to the dialled node"
        assert len(s.get_many_at("node-c")) == 0


# ---- get-many by owner and by copy holder ----------------------------------------------------


@aio
async def test_a_get_many_is_split_by_owner_with_no_view_held_beforehand(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        of_a = s.keys_owned_by("node-a", 10)
        of_c = s.keys_owned_by("node-c", 10)
        ids = [doc_id for pair in zip(of_a, of_c, strict=True) for doc_id in pair]
        results = await s.client.bucket("app", "User").get_many(ids)
        assert [read_ids(seen) for seen in s.get_many_at("node-a")] == [[hex_of(i) for i in of_a]]
        assert [read_ids(seen) for seen in s.get_many_at("node-c")] == [[hex_of(i) for i in of_c]]
        assert len(s.get_many_at("node-b")) == 0
        assert len(results) == 20


@aio
async def test_keys_sent_as_local_go_to_a_copy_holder_and_fewer_members_cover_them(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, rf=2) as s:
        ids = [
            doc_id
            for member in ("node-a", "node-b", "node-c")
            for doc_id in s.keys_owned_by(member, 8)
        ]
        bucket = s.client.bucket("app", "User")
        results = await s.client.get_many(
            [GetManyKey(bucket, doc_id, local=True) for doc_id in ids]
        )
        assert all_found(results)
        frames = [
            seen for member in ("node-a", "node-b", "node-c") for seen in s.get_many_at(member)
        ]
        for seen in frames:
            for read in seen.request.reads:
                assert read.options is not None and read.options.local is True, "asks for a copy"
                doc_id = next(i for i in ids if hex_of(i) == read.encoded_id.hex())
                assert seen.member in s.copies_of(doc_id), (
                    f"{doc_id} went to a holder of its copies"
                )
        assert sum(len(seen.request.reads) for seen in frames) == len(ids), "every key sent once"
        assert len(frames) == 2, "two members hold a copy of every slot at RF 2: two frames, not 3"


@aio
async def test_a_member_that_cannot_be_reached_is_skipped_its_keys_go_to_the_second_copy(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        of_a = s.keys_owned_by("node-a", 10)
        of_c = s.keys_owned_by("node-c", 10)
        await s.stop("node-c")
        results = await s.client.bucket("app", "User").get_many([*of_a, *of_c])
        assert all_found(results), "no key failed"
        assert all(s.copies_of(doc_id)[1] == "node-a" for doc_id in of_c)
        assert sum(len(seen.request.reads) for seen in s.get_many_at("node-a")) == 20
        assert s.client.view is not None
        assert s.client.view.pools["node-c"].status == "dead"


@aio
async def test_a_member_whose_key_is_not_pinned_is_never_sent_a_byte_of_a_request(
    identity: faketls.Identity, stranger: faketls.Identity
) -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        async with (
            harness(identity) as world,
            route_scene(world, strangers={"node-c": stranger}) as s,
        ):
            of_a = s.keys_owned_by("node-a", 6)
            of_c = s.keys_owned_by("node-c", 6)
            results = await s.client.bucket("app", "User").get_many([*of_a, *of_c])
            assert all_found(results)
            assert s.cluster.by_id("node-c").frames == [], "node-c was sent no ring frame"
            server = s.cluster.by_id("node-c").ring.server
            assert server.total_bytes_received() < 2048, "refused before any login"
            assert s.client.view is not None
            assert s.client.view.pools["node-c"].status == "untrusted"
            # Once untrusted, a later call plans around it at once and says so once.
            await s.client.bucket("app", "User").get_many([*of_a, *of_c])
            named = [w for w in caught if "not pinned" in str(w.message)]
            assert len(named) == 1, "one warning for the client, naming the fix"
            assert "fingerprint" in str(named[0].message)
            assert s.cluster.by_id("node-c").frames == []


# ---- lone keyed calls (K1) -------------------------------------------------------------------


@aio
async def test_a_lone_read_goes_to_the_owner_of_its_key(identity: faketls.Identity) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        document = await s.client.bucket("app", "User").get(doc_id)
        assert document_id(document) == hex_of("x"), "the answer is the scene's"
        assert len(s.keyed_at("node-c")) == 1
        assert len(s.keyed_at("node-a")) == 0
        assert s.topology_requests() == 1


@aio
async def test_a_lone_write_goes_to_the_owner_of_its_key_and_so_does_a_store_verb(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        await s.client.bucket("app", "User").push(doc_id, "Purchases", {"sku": 1})
        assert len(s.keyed_at("node-c")) == 2
        assert len(s.keyed_at("node-a")) + len(s.keyed_at("node-b")) == 0


@aio
async def test_a_lone_call_with_no_view_goes_to_the_dialled_node_and_the_fetch_is_not_repeated(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_topology=no_topology) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await s.client.bucket("app", "User").get(doc_id)
        await s.client.bucket("app", "User").get(doc_id)
        assert len(s.keyed_at("node-a")) == 2
        assert s.topology_requests() == 1


@aio
async def test_the_view_one_call_fetched_serves_the_next_whatever_it_is(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        ids = s.keys_owned_by("node-c", 4)
        await s.client.bucket("app", "User").get_many(ids)
        await s.client.bucket("app", "User").get(ids[0])
        assert s.topology_requests() == 1
        assert len(s.keyed_at("node-c")) == 1


# ---- what a lone call sends twice (K2) -------------------------------------------------------


@aio
async def test_k2_read_never_sent_a_member_that_cannot_be_dialled_goes_once_to_the_next_copy(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        await s.stop("node-c")
        document = await s.client.bucket("app", "User").get(doc_id)
        assert document_id(document) == hex_of("x")
        assert len(s.keyed_at("node-a")) == 1
        assert s.client.view is not None
        assert s.client.view.pools["node-c"].status == "dead", "the owner was tried first"


@aio
async def test_k2_write_never_sent_no_byte_left_so_the_write_goes_once_to_the_next_copy(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        await s.stop("node-c")
        result = await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        assert result.outcome == "applied"
        assert len(s.keyed_at("node-a")) == 1, "the next copy heard it once"
        assert len(s.keyed_at("node-b")) == 0
        assert s.client.view is not None
        assert s.client.view.pools["node-c"].status == "dead", "the owner was tried first"


@aio
async def test_k2_read_connection_ended_after_send_is_sent_once_more_under_the_same_id(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=kill_node_c) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        document = await s.client.bucket("app", "User").get(doc_id)
        assert document_id(document) == hex_of("x")
        assert len(s.keyed_at("node-c")) == 1
        assert len(s.keyed_at("node-a")) == 1
        assert s.keyed_at("node-a")[0].request_id == s.keyed_at("node-c")[0].request_id


@aio
async def test_k2_write_connection_ended_after_send_is_sent_once_more_to_the_same_node_c2(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=kill_node_c) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        with pytest.raises(UnknownOutcomeError) as raised:
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        assert declared_unknown_outcome(raised.value)
        assert "may or may not have applied it (request id " in raised.value.message
        assert raised.value.request_id is not None
        assert len(raised.value.request_id) == 32
        await asyncio.sleep(0.05)  # a third send, if there were one, would have arrived by now
        sent = s.keyed_at("node-c")
        assert len(sent) == 2, "the lost send and its one resend"
        assert sent[1].request_id == sent[0].request_id, "under the same id"
        assert len(s.keyed_at("node-a")) + len(s.keyed_at("node-b")) == 0, "to no other member"


@aio
async def test_k2_read_with_no_resend_a_connection_ended_after_send_is_not_followed_by_a_send(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world, client={"no_resend": True}, on_keyed=kill_node_c) as s,
    ):
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        with pytest.raises(errors.HoardDBError):
            await s.client.bucket("app", "User").get(doc_id)
        await asyncio.sleep(0.05)
        assert len(s.keyed_at("node-c")) == 1
        assert len(s.keyed_at("node-a")) == 0


@aio
async def test_k2_not_owner_is_returned_as_it_came_sent_to_no_other_member_and_the_view_is_asked(
    identity: faketls.Identity,
) -> None:
    def not_owner(member: str, _request: Any, received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        refuse("NOT_OWNER", "node-c does not own the slot")(received.request_id, on)
        return True

    async with harness(identity) as world, route_scene(world, on_keyed=not_owner) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        before = s.topology_requests()
        with pytest.raises(NotOwnerError):
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        assert len(s.keyed_at("node-a")) + len(s.keyed_at("node-b")) == 0
        assert len(s.keyed_at("node-c")) == 1
        await until(lambda: s.topology_requests() > before, "the background to ask for the view")


@aio
async def test_a_refusal_that_passes_by_itself_is_sent_again_to_the_owner_under_the_same_id(
    identity: faketls.Identity,
) -> None:
    refused: list[bool] = []

    def no_quorum_once(member: str, _request: Any, received: Any, on: Any) -> bool:
        if member != "node-c" or refused:
            return False
        refused.append(True)
        refuse("NO_QUORUM", "the node refuses writes until a quorum is back")(
            received.request_id, on
        )
        return True

    async with harness(identity) as world, route_scene(world, on_keyed=no_quorum_once) as s:
        (doc_id,) = s.keys_owned_by("node-c", 1)
        await holding(s)
        result = await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        assert result.outcome == "applied"
        sent = s.keyed_at("node-c")
        assert len(sent) == 2
        assert sent[1].request_id == sent[0].request_id
        assert len(s.keyed_at("node-a")) == 0


@aio
async def test_a_member_that_is_not_pinned_is_not_sent_a_lone_call_it_goes_to_the_next_copy(
    identity: faketls.Identity, stranger: faketls.Identity
) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        async with (
            harness(identity) as world,
            route_scene(world, strangers={"node-c": stranger}) as s,
        ):
            (doc_id,) = s.keys_owned_by("node-c", 1)
            await holding(s)
            await s.client.bucket("app", "User").get(doc_id)
            assert s.cluster.by_id("node-c").frames == []
            assert len(s.keyed_at("node-a")) == 1
            assert s.client.view is not None
            assert s.client.view.pools["node-c"].status == "untrusted", "its key is not pinned"
