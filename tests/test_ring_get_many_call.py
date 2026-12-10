# SPDX-License-Identifier: Apache-2.0
"""The get-many call of a RingClient and RingBucket (unit 10, the API part): keys of any buckets are
split by owner through plan_frames, each frame is at most 255 keys, the results come back in the
caller's order, and a frame sent a second time carries the id of the first. The view is held by the
test here; fetching it by itself is unit 11's. The 14 plans of ring-routing.json are replayed
through the client on a fake cluster whose topology is the file's: the frames each member receives
and the keys no member could carry are the rows' frames and unreachable. Node's
ring-get-many-call tests, one for one."""

from __future__ import annotations

from typing import Any

import pytest

import faketls
import rawbson
import ringvec
from aiokit import aio
from clusterrig import start_cluster
from docscene import USER_FIELDS, describing
from hoarddb import errors
from hoarddb._core import opcodes
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import RingClient, RingClientOptions
from hoarddb.ring._constants import CODES, OPCODE, READ_CLASS
from hoarddb.ring._errors import RingError
from hoarddb.ring._get_many import GetManyFound, GetManyNotFound, decode_ring_get_many
from hoarddb.ring._get_many_call import GetManyFailed, GetManyKey
from hoarddb.ring._primitives import encode_string_id
from ringserver import RING_REPLY, harness, until
from ringtopology import (
    ReplyParts,
    blob_of,
    database_row,
    int32_of,
    int64_of,
    member_row,
    reply_document,
    table_of,
)
from routescene import (
    SeenGetMany,
    document_id,
    found_answers,
    found_document,
    hex_of,
    route_scene,
)

ADMIN = OPCODE["OpRingAdmin"]
GET_MANY = OPCODE["OpRingGetMany"]


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("get-many-id"), "ring")


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def error_answer(code: str, message: str) -> dict[str, bytes]:
    """The error answer of one key: the payload of an ERROR frame."""
    return {
        "error": rawbson.document(
            rawbson.element(0x10, "code", rawbson.int32(code_of(code))),
            rawbson.string_element("message", message),
        )
    }


def found_reply(doc_id: str) -> dict[str, bytes]:
    return {
        "reply": write_canonical(
            "RingReplyDoc", {"found": True, "elements": [found_document(doc_id)]}
        )
    }


def read_ids(seen: SeenGetMany) -> list[str]:
    return [read.encoded_id.hex() for read in seen.request.reads]


def found_ids(results: list[Any]) -> list[str]:
    assert all(isinstance(result, GetManyFound) for result in results), results
    return [document_id(result.document) for result in results]


# ---- the 14 plans of the routing vectors, through the client ---------------------------------

VECTORS = ringvec.load_ring_routing()
PLACEMENT_OF_HEX = {
    placement["encoded_id_hex"]: index for index, placement in enumerate(VECTORS["placements"])
}


def vector_topology(address: dict[str, str]) -> bytes:
    """The topology the file describes: its members, its placements ranked first in their slots,
    and its two databases."""
    sorted_ids = sorted(member["id"] for member in VECTORS["members"])
    rank_of_slot: dict[int, list[str]] = {}
    for placement in VECTORS["placements"]:
        held = rank_of_slot.get(placement["slot"])
        if held is None or len(placement["copies"]) > len(held):
            rank_of_slot[placement["slot"]] = placement["copies"]
    for placement in VECTORS["placements"]:
        longest = rank_of_slot[placement["slot"]]
        assert longest[: len(placement["copies"])] == placement["copies"], placement["id"]
    rows = [
        member_row(
            3 if member["state"] == "down" else 2,
            1,
            member["id"],
            "192.0.2.1:4433",
            address[member["id"]] if member["id"] in address else str(member["client_address"]),
        )
        for member in sorted(VECTORS["members"], key=lambda member: member["id"])
    ]

    def ranks(slot: int) -> list[int]:
        first = rank_of_slot.get(slot, [])
        return [
            sorted_ids.index(member_id)
            for member_id in [*first, *(m for m in sorted_ids if m not in first)]
        ]

    return reply_document(
        ReplyParts(
            epoch=int64_of(4),
            state_seq=int64_of(9),
            voters=int32_of(3),
            members=blob_of(*rows),
            table=table_of(ranks),
            databases=[
                database_row(database["name"], index + 1, database["rf"])
                for index, database in enumerate(VECTORS["databases"])
            ],
        )
    )


def test_the_routing_vectors_hold_the_14_plans() -> None:
    assert len(VECTORS["plans"]) == 14


@aio
@pytest.mark.parametrize("row", VECTORS["plans"], ids=lambda row: str(row["name"]))
async def test_get_many_sends_the_frames_of_the_plan_row_and_reports_its_unreachable_keys(
    identity: faketls.Identity, row: dict[str, Any]
) -> None:
    seen_at: dict[str, list[list[str]]] = {}
    describe = describing(USER_FIELDS)

    def on_ring(member: Any, received: Any, on: Any) -> None:
        if received.opcode == ADMIN:
            describe(received, on)
            return
        request = decode_ring_get_many(received.payload)
        names = [
            f"{PLACEMENT_OF_HEX[read.encoded_id.hex()]}"
            f"{'L' if read.options is not None and read.options.local else ''}"
            for read in request.reads
        ]
        seen_at.setdefault(member.id, []).append(names)
        on.reply(RING_REPLY, received.request_id, found_answers(request))

    async with harness(identity) as world:
        cluster = await start_cluster(
            world, ["home", "node-a", "node-b", "node-c"], on_ring=on_ring
        )
        cluster.reply_with = lambda: vector_topology(
            {name: cluster.by_id(name).address for name in ("node-a", "node-b", "node-c")}
        )
        home = cluster.by_id("home")
        client = await RingClient.connect(
            RingClientOptions(
                connection=world.options(home.ring),
                pool_size=1,
                backoff_random=lambda: 0.01,
                get_many_split_min=row["split_min"],
            )
        )
        try:
            client.hold_view(await client.topology())
            view = client.view
            assert view is not None
            for member_id in ("node-a", "node-b", "node-c", "node-d"):
                if member_id not in row["usable"]:
                    view.pools[member_id].note_dial("failed")
            for database in VECTORS["databases"]:
                # learned while the dialled node still answers
                await client.describe_bucket(
                    database["name"], "users" if database["name"] == "app" else "events"
                )
            if not row["dialled_usable"]:
                # a pool with an open connection is not marked dead by a failed dial
                client.home_pool.links[0].close()
                await until(lambda: client.home_pool.open_links() == 0, "the dialled link to close")
                client.home_pool.note_dial("failed")
            keys: list[GetManyKey] = []
            for key in row["keys"]:
                placement = VECTORS["placements"][key["placement"]]
                keys.append(
                    GetManyKey(
                        client.bucket(placement["database"], placement["bucket"]),
                        placement["id"],
                        local=bool(key["local"]),
                    )
                )
            results = await client.get_many(keys)
            assert len(results) == len(keys)

            def position_of(name: str) -> int:
                return next(
                    at
                    for at, key in enumerate(row["keys"])
                    if f"{key['placement']}{'L' if key['local'] else ''}" == name
                )

            received = {
                ("" if member == "home" else member): sorted(
                    ([position_of(name) for name in names] for names in frames),
                    key=lambda frame: frame[0],
                )
                for member, frames in seen_at.items()
            }
            want: dict[str, list[list[int]]] = {}
            for planned in row["frames"]:
                want.setdefault(planned["member"], []).append(planned["keys"])
            assert sorted(received) == sorted(want), "the members that received a frame"
            for member, frames in want.items():
                assert received[member] == sorted(frames, key=lambda frame: frame[0]), member
            refused = [at for at, result in enumerate(results) if isinstance(result, GetManyFailed)]
            assert refused == row["unreachable"], (
                "the keys no node could carry are that key's error"
            )
            for at, result in enumerate(results):
                if isinstance(result, GetManyFailed):
                    continue
                assert isinstance(result, GetManyFound), f"key {at} is found"
                placement = VECTORS["placements"][row["keys"][at]["placement"]]
                assert document_id(result.document) == placement["encoded_id_hex"], at
        finally:
            await client.aclose()


# ---- the call, on a fake cluster of three ------------------------------------------------------


@aio
async def test_a_call_of_2_keys_or_more_is_one_frame_per_owner_and_results_keep_key_order(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        of_a = s.keys_owned_by("node-a", 10)
        of_c = s.keys_owned_by("node-c", 10)
        ids = [id_ for pair in zip(of_a, of_c, strict=True) for id_ in pair]  # a, c, a, c, ...
        results = await s.client.bucket("app", "User").get_many(ids)
        assert len(s.get_many_at("node-a")) == 1
        assert len(s.get_many_at("node-c")) == 1
        assert len(s.get_many_at("node-b")) == 0
        assert read_ids(s.get_many_at("node-a")[0]) == [hex_of(id_) for id_ in of_a]
        assert read_ids(s.get_many_at("node-c")[0]) == [hex_of(id_) for id_ in of_c]
        assert found_ids(results) == [hex_of(id_) for id_ in ids]


@aio
async def test_a_call_under_the_split_threshold_is_one_frame_to_the_dialled_node(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        (doc_id,) = s.keys_owned_by("node-c", 1)
        results = await s.client.bucket("app", "User").get_many([doc_id])
        assert len(s.get_many_at("node-a")) == 1, "the dialled node got the one frame"
        assert len(s.get_many_at("node-c")) == 0
        assert isinstance(results[0], GetManyFound)


@aio
async def test_600_keys_are_three_frames_in_order_255_255_and_90(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        ids = s.keys_owned_by("node-c", 600)
        results = await s.client.bucket("app", "User").get_many(ids)
        order = [hex_of(id_) for id_ in ids]
        frames = sorted(
            (read_ids(seen) for seen in s.get_many_at("node-c")),
            key=lambda frame: order.index(frame[0]),
        )
        assert [len(frame) for frame in frames] == [255, 255, 90]
        assert [key for frame in frames for key in frame] == order, "the keys stay in order"
        assert len(s.get_many_at("node-a")) + len(s.get_many_at("node-b")) == 0
        assert found_ids(results) == order


@aio
async def test_a_frame_is_cut_per_owner_300_keys_of_one_owner_and_10_of_another(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        of_c = s.keys_owned_by("node-c", 300)
        of_b = s.keys_owned_by("node-b", 10)
        await s.client.bucket("app", "User").get_many([*of_c, *of_b])
        assert sorted(len(seen.request.reads) for seen in s.get_many_at("node-c")) == [45, 255]
        assert [len(seen.request.reads) for seen in s.get_many_at("node-b")] == [10]


@aio
async def test_a_second_send_reuses_the_request_id_of_the_first(
    identity: faketls.Identity,
) -> None:
    def destroy_at_node_c(seen: SeenGetMany, _received: Any, on: Any) -> bool:
        if seen.member != "node-c":
            return False
        on.destroy()  # the frame arrived and the connection ends before any answer
        return True

    async with harness(identity) as world, route_scene(world, on_get_many=destroy_at_node_c) as s:
        s.client.hold_view(await s.client.topology())
        ids = s.keys_owned_by("node-c", 6)  # at rf 2 over three members node-a is the second copy
        results = await s.client.bucket("app", "User").get_many(ids)
        assert all(isinstance(result, GetManyFound) for result in results), "every key was read"
        first = s.get_many_at("node-c")
        second = s.get_many_at("node-a")
        assert len(first) == 1
        assert len(second) == 1
        assert read_ids(second[0]) == read_ids(first[0]), "the same keys went again"
        assert second[0].request_id == first[0].request_id, "under the same request id"


@aio
async def test_a_frame_refused_with_schema_not_current_describes_again_and_resends_under_its_id(
    identity: faketls.Identity,
) -> None:
    refused: list[bool] = []

    def refuse_once(seen: SeenGetMany, received: Any, on: Any) -> bool:
        if refused:
            return False
        refused.append(True)
        answers = [
            error_answer("SCHEMA_NOT_CURRENT", "the declaration changed. Describe the bucket again")
            for _ in seen.request.reads
        ]
        reply = write_canonical("RingReplyDoc", {"outcome": "partial", "answers": answers})
        on.reply(RING_REPLY, received.request_id, reply)
        return True

    async with harness(identity) as world, route_scene(world, on_get_many=refuse_once) as s:
        s.client.hold_view(await s.client.topology())
        ids = s.keys_owned_by("node-c", 4)
        results = await s.client.bucket("app", "User").get_many(ids)
        assert all(isinstance(result, GetManyFound) for result in results)
        assert len(s.frames_at("node-a", ADMIN)) == 2, "the bucket was described again"
        sent = s.get_many_at("node-c")
        assert len(sent) == 2
        assert sent[1].request_id == sent[0].request_id


@aio
async def test_a_miss_is_an_answer_and_a_refused_key_is_that_keys_error_only(
    identity: faketls.Identity,
) -> None:
    def mixed(seen: SeenGetMany, received: Any, on: Any) -> bool:
        answers: list[dict[str, bytes]] = []
        for at, read in enumerate(seen.request.reads):
            if at == 0:
                answers.append({"reply": write_canonical("RingReplyDoc", {"found": False})})
            elif at == 1:
                answers.append(
                    error_answer("PERMISSION_DENIED", "this session cannot use that bucket")
                )
            else:
                answers.append(found_reply(read.encoded_id.hex()))
        reply = write_canonical("RingReplyDoc", {"outcome": "partial", "answers": answers})
        on.reply(RING_REPLY, received.request_id, reply)
        return True

    async with harness(identity) as world, route_scene(world, on_get_many=mixed) as s:
        s.client.hold_view(await s.client.topology())
        ids = s.keys_owned_by("node-c", 3)
        results = await s.client.bucket("app", "User").get_many(ids)
        assert isinstance(results[0], GetManyNotFound)
        assert isinstance(results[1], GetManyFailed)
        assert isinstance(results[1].error, RingError)
        assert results[1].error.code == "PERMISSION_DENIED"
        assert isinstance(results[2], GetManyFound)


@aio
async def test_a_key_that_cannot_be_built_is_that_keys_error_and_the_others_are_still_read(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        (good,) = s.keys_owned_by("node-c", 1)
        results = await s.client.bucket("app", "User").get_many([good, "\ud800", "x" * 5000])
        assert isinstance(results[0], GetManyFound)
        assert isinstance(results[1], GetManyFailed)
        assert isinstance(results[1].error, errors.InvalidArgumentError), "not UTF-8"
        assert isinstance(results[2], GetManyFailed)
        assert isinstance(results[2].error, errors.InvalidArgumentError), "over the id limit"


@aio
async def test_a_bucket_of_another_client_and_no_keys_are_refused_or_empty_before_a_send(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world) as s,
        route_scene(world) as other,
    ):
        s.client.hold_view(await s.client.topology())
        with pytest.raises(errors.InvalidArgumentError, match="another client"):
            await s.client.get_many([GetManyKey(other.client.bucket("app", "User"), "a")])
        assert await s.client.get_many([]) == []
        assert s.frames_at("node-a", GET_MANY) == []


@aio
async def test_a_key_with_fields_is_a_get_fields_and_the_whole_document_is_a_get(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        first, second = s.keys_owned_by("node-c", 2)
        bucket = s.client.bucket("app", "User")
        await s.client.get_many(
            [GetManyKey(bucket, first, fields=["Name"]), GetManyKey(bucket, second)]
        )
        reads = s.get_many_at("node-c")[0].request.reads
        assert [read.klass for read in reads] == [
            READ_CLASS["RingClassGetFields"],
            READ_CLASS["RingClassGet"],
        ]
        assert reads[0].field_names == ["Name"]


@aio
async def test_a_refusal_of_a_whole_frame_raises_that_refusal_and_no_results(
    identity: faketls.Identity,
) -> None:
    def refuse_node_c(seen: SeenGetMany, received: Any, on: Any) -> bool:
        if seen.member != "node-c":
            return False
        on.reply(
            opcodes.ERROR,
            received.request_id,
            rawbson.document(
                rawbson.element(0x10, "code", rawbson.int32(code_of("INVALID_ARGUMENT"))),
                rawbson.string_element("message", "the frame is refused"),
            ),
        )
        return True

    async with harness(identity) as world, route_scene(world, on_get_many=refuse_node_c) as s:
        s.client.hold_view(await s.client.topology())
        keys = [*s.keys_owned_by("node-a", 3), *s.keys_owned_by("node-c", 3)]
        with pytest.raises(RingError) as raised:
            await s.client.bucket("app", "User").get_many(keys)
        assert raised.value.code == "INVALID_ARGUMENT"


@aio
async def test_a_key_never_loses_its_place_the_same_id_twice_is_two_results(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world) as s:
        s.client.hold_view(await s.client.topology())
        (doc_id,) = s.keys_owned_by("node-b", 1)
        results = await s.client.bucket("app", "User").get_many([doc_id, doc_id])
        assert len(results) == 2
        assert len(read_ids(s.get_many_at("node-b")[0])) == 2
        assert read_ids(s.get_many_at("node-b")[0]) == [encode_string_id(doc_id).hex()] * 2
