# SPDX-License-Identifier: Apache-2.0
"""Retries (unit 12): what a lone keyed call sends again, held against a fake cluster of three
members. The pure rule (repeat kinds, which refusals pass, the backoff) is held by
test_ring_repeat.py; this file holds the one resend of a lone write whose connection ended (the C2
rule: the same id, once, to the same node, never after the caller's deadline), the resend of a
claim refused NOT_OWNER by a view taken before its database existed, the refusals that must not be
sent again, and no_resend. Node's ring-retries tests, one for one."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from typing import Any

import pytest

import faketls
import rawbson
from aiokit import aio
from hoarddb import errors
from hoarddb._core import opcodes
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import CallOptions
from hoarddb.ring._constants import CODES
from hoarddb.ring._errors import refusal_of
from hoarddb.ring._outcome import UnknownOutcomeError, declared_unknown_outcome
from hoarddb.ring._primitives import encode_string_id
from hoarddb.ring._slot import ring_slot
from hoarddb.ring._topology import decode_ring_topology, ring_owner_of
from ringserver import RING_REPLY, FakeConnection, Harness, harness
from ringtopology import (
    ReplyParts,
    blob_of,
    database_row,
    int32_of,
    int64_of,
    member_row,
    reply_document,
    rotation,
    table_of,
)
from routescene import RouteScene, route_scene

MEMBERS = ("node-a", "node-b", "node-c")
OnKeyed = Callable[[str, Any, Any, Any], bool]


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("retries-id"), "ring")


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def refuse(code: str, message: str) -> Callable[[bytes, Any], None]:
    payload = rawbson.document(
        rawbson.element(0x10, "code", rawbson.int32(code_of(code))),
        rawbson.string_element("message", message),
    )
    return lambda request_id, on: on.reply(opcodes.ERROR, request_id, payload)


def total(s: RouteScene) -> int:
    return sum(len(s.keyed_at(member)) for member in MEMBERS)


def ids_at(s: RouteScene, member: str) -> list[bytes]:
    return [seen.request_id for seen in s.keyed_at(member)]


def close_first() -> OnKeyed:
    """Closes the connection under the first lone keyed frame of node-c and answers the next as the
    scene's default does (applied)."""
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


def close_first_then_refuse(code: str) -> OnKeyed:
    """Closes the connection under the first lone keyed frame of node-c and refuses every later one
    with ``code``."""
    seen: list[bool] = []

    def on_keyed(member: str, _request: Any, received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        seen.append(True)
        if len(seen) == 1:
            on.destroy()
            return True
        refuse(code, "the scene refuses the resend")(received.request_id, on)
        return True

    return on_keyed


def close_always(member: str, _request: Any, _received: Any, on: Any) -> bool:
    if member != "node-c":
        return False
    on.destroy()
    return True


def hold_node_c(member: str, _request: Any, _received: Any, _on: Any) -> bool:
    """Takes every frame of node-c and never answers."""
    return member == "node-c"


def refuse_always(code: str) -> OnKeyed:
    def on_keyed(member: str, _request: Any, received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        refuse(code, "the scene refuses")(received.request_id, on)
        return True

    return on_keyed


async def ready(s: RouteScene) -> str:
    (doc_id,) = s.keys_owned_by("node-c", 1)
    s.client.hold_view(await s.client.topology())
    return doc_id


@aio
async def test_a_lost_reply_is_resent_once_with_the_same_id(identity: faketls.Identity) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=close_first()) as s:
        doc_id = await ready(s)
        request_id = s.client.next_request_id()
        result = await s.client.bucket("app", "User").insert(
            doc_id, {"Name": "Ada"}, CallOptions(request_id=request_id)
        )
        assert result.outcome == "applied"
        assert ids_at(s, "node-c") == [request_id, request_id], "the lost send and its one resend"
        assert total(s) == 2, "the resend goes to the same owner and to no other copy"


@aio
async def test_a_lost_reply_is_resent_once_for_a_store_verb_and_a_second_loss_is_unknown(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=close_always) as s:
        doc_id = await ready(s)
        request_id = s.client.next_request_id()
        with pytest.raises(UnknownOutcomeError) as raised:
            await s.client.bucket("app", "User").push(
                doc_id, "Purchases", {"Item": "book", "Qty": 1}, CallOptions(request_id=request_id)
            )
        assert declared_unknown_outcome(raised.value)
        assert f"request id {request_id.hex()}" in raised.value.message
        await asyncio.sleep(0.05)  # a third send, if there were one, would have arrived by now
        assert ids_at(s, "node-c") == [request_id, request_id], "two sends, never three"
        assert total(s) == 2


@pytest.mark.parametrize(
    "code",
    [
        "NO_QUORUM",
        "DECL_UNAVAILABLE",
        "LEASE_LAPSED",
        "STOPPING",
        "NOT_OWNER",
        "STALE_EPOCH",
        "UNAVAILABLE",
        "OWNER_DOWN",
    ],
)
@aio
async def test_a_refused_resend_is_unknown_wraps_the_refusal_and_is_never_followed_by_a_third(
    identity: faketls.Identity, code: str
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world, on_keyed=close_first_then_refuse(code)) as s,
    ):
        doc_id = await ready(s)
        request_id = s.client.next_request_id()
        with pytest.raises(UnknownOutcomeError) as raised:
            await s.client.bucket("app", "User").insert(
                doc_id, {"Name": "Ada"}, CallOptions(request_id=request_id)
            )
        assert declared_unknown_outcome(raised.value), "the first send may have been applied"
        refusal = refusal_of(raised.value)
        assert refusal is not None and refusal.code == code, "the refusal stays reachable"
        await asyncio.sleep(0.05)
        assert len(s.keyed_at("node-c")) == 2, "the lost send and its one resend"


@aio
async def test_a_write_is_not_resent_after_the_caller_cancelled(identity: faketls.Identity) -> None:
    tasks: list[asyncio.Task[object]] = []

    def cancel_then_close(member: str, _request: Any, _received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        tasks[0].cancel()
        on.destroy()
        return True

    async with harness(identity) as world, route_scene(world, on_keyed=cancel_then_close) as s:
        doc_id = await ready(s)
        call = asyncio.ensure_future(s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"}))
        tasks.append(call)
        with pytest.raises(asyncio.CancelledError):
            await call
        await asyncio.sleep(0.05)
        assert total(s) == 1, "no resend after the call ended"


def close_after(seconds: float) -> OnKeyed:
    """Holds the first frame of node-c unanswered for ``seconds``, then closes the connection."""

    def on_keyed(member: str, _request: Any, _received: Any, on: Any) -> bool:
        if member != "node-c":
            return False
        asyncio.get_running_loop().call_later(seconds, on.destroy)
        return True

    return on_keyed


@aio
async def test_a_write_whose_deadline_is_gone_when_the_connection_ends_is_sent_once(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=close_after(0.15)) as s:
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError):
            await s.client.bucket("app", "User").insert(
                doc_id, {"Name": "Ada"}, CallOptions(timeout=0.1)
            )
        await asyncio.sleep(0.2)
        assert total(s) == 1, "no resend after the deadline"


@aio
async def test_a_write_nobody_answers_before_the_request_timeout_is_sent_once(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(
            world,
            client={"request_timeout": 0.3},
            on_keyed=hold_node_c,
        ) as s,
    ):
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError):
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        assert total(s) == 1, "no resend after the timeout"


@aio
async def test_no_resend_sends_a_write_whose_connection_ended_once_and_says_unknown(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world, client={"no_resend": True}, on_keyed=close_first()) as s,
    ):
        doc_id = await ready(s)
        with pytest.raises(UnknownOutcomeError):
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        await asyncio.sleep(0.05)
        assert total(s) == 1


@aio
async def test_no_resend_sends_once_whatever_refusal_comes_even_no_quorum(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world, client={"no_resend": True}, on_keyed=refuse_always("NO_QUORUM")) as s,
    ):
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError) as raised:
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        refusal = refusal_of(raised.value)
        assert refusal is not None and refusal.code == "NO_QUORUM"
        assert total(s) == 1


@pytest.mark.parametrize(
    "code",
    [
        "NOT_OWNER",
        "STALE_EPOCH",
        "OWNER_DOWN",
        "PERMISSION_DENIED",
        "NOT_FOUND",
        "INVALID_ARGUMENT",
    ],
)
@aio
async def test_a_refusal_that_does_not_pass_is_not_retried(
    identity: faketls.Identity, code: str
) -> None:
    async with harness(identity) as world, route_scene(world, on_keyed=refuse_always(code)) as s:
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError) as raised:
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        refusal = refusal_of(raised.value)
        assert refusal is not None and refusal.code == code
        assert total(s) == 1, "sent once"


@aio
async def test_a_push_answered_unavailable_with_no_word_is_not_retried(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(world, on_keyed=refuse_always("UNAVAILABLE")) as s,
    ):
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError):
            await s.client.bucket("app", "User").push(
                doc_id, "Purchases", {"Item": "book", "Qty": 1}
            )
        assert total(s) == 1


@aio
async def test_a_refusal_that_passes_by_itself_is_sent_again_under_the_one_id_until_the_deadline(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        route_scene(
            world,
            client={"request_timeout": 0.4, "backoff_random": lambda: 0.05},
            on_keyed=refuse_always("NO_QUORUM"),
        ) as s,
    ):
        doc_id = await ready(s)
        with pytest.raises(errors.HoardDBError) as raised:
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        refusal = refusal_of(raised.value)
        assert refusal is not None and refusal.code == "NO_QUORUM"
        ids = ids_at(s, "node-c")
        assert len(ids) >= 2, f"sent again, {len(ids)} sends"
        assert len(set(ids)) == 1, "every send under the one id"


@aio
async def test_the_resend_goes_only_to_the_node_that_heard_the_first_send(
    identity: faketls.Identity,
) -> None:
    holder: list[RouteScene] = []

    def retire_owner(member: str, _request: Any, _received: Any, _on: Any) -> bool:
        if member != "node-c":
            return False
        # The owner's connection ends and the client learns the member is gone before it could
        # resend.
        assert holder[0].client.view is not None
        pool = holder[0].client.view.pools["node-c"]
        pool.retire("node-c")
        pool.note_dial("failed")
        return True

    async with harness(identity) as world, route_scene(world, on_keyed=retire_owner) as s:
        holder.append(s)
        doc_id = await ready(s)
        with pytest.raises(UnknownOutcomeError):
            await s.client.bucket("app", "User").insert(doc_id, {"Name": "Ada"})
        await asyncio.sleep(0.05)
        assert len(s.keyed_at("node-c")) == 1, "the one send"
        assert len(s.keyed_at("node-a")) + len(s.keyed_at("node-b")) == 0, (
            "a copy that might not hold the dedupe window is never sent the resend"
        )


# ---- a claim refused by a view taken before its database existed --------------------------------

FRESH_LEASE = bytes([0x5C]) * 16


def fresh_reply(s: RouteScene) -> bytes:
    """The topology the cluster answers with once database ``fresh`` exists: state_seq 10, fresh at
    RF 1."""
    return reply_document(
        ReplyParts(
            epoch=int64_of(4),
            state_seq=int64_of(10),
            voters=int32_of(len(MEMBERS)),
            members=blob_of(
                *(
                    member_row(2, 1, member, "192.0.2.1:4433", s.cluster.by_id(member).address)
                    for member in MEMBERS
                )
            ),
            table=table_of(rotation(len(MEMBERS))),
            databases=[database_row("app", 1, 2), database_row("fresh", 99, 1)],
        )
    )


def owned_by_in_fresh(s: RouteScene, member: str) -> str:
    """The first id ``k0``, ``k1``, ... that ``member`` owns in database ``fresh`` at RF 1, by the
    view that lists it."""
    view = decode_ring_topology(fresh_reply(s))
    for at in range(100_000):
        doc_id = f"k{at}"
        owner = ring_owner_of(view, "fresh", ring_slot("fresh", "User", encode_string_id(doc_id)))
        if owner is not None and owner.id == member:
            return doc_id
    raise AssertionError(f"no id of database fresh is owned by {member}")


@contextlib.asynccontextmanager
async def stale_view_claim(
    world: Harness, *, refuse_owner: bool
) -> AsyncGenerator[tuple[RouteScene, str]]:
    """A client whose held view was taken before database ``fresh`` existed, and an id of fresh that
    the view that lists fresh places on node-c. The claim goes to the dialled node, which does not
    forward it; every later topology request answers with the view that lists fresh.
    ``refuse_owner`` refuses the claim at node-c too."""
    holder: list[RouteScene] = []
    moved = {"view": False}

    def on_topology(member: str, received: Any, on: FakeConnection) -> bool:
        if not moved["view"]:
            return False
        on.reply(RING_REPLY, received.request_id, fresh_reply(holder[0]))
        return True

    def on_keyed(member: str, _request: Any, received: Any, on: FakeConnection) -> bool:
        if member == "node-a" or (refuse_owner and member == "node-c"):
            refuse("NOT_OWNER", f"{member} does not own the slot")(received.request_id, on)
            return True
        if member == "node-c":
            on.reply(
                RING_REPLY,
                received.request_id,
                write_canonical("RingReplyDoc", {"write_outcome": "applied", "lease": FRESH_LEASE}),
            )
            return True
        return False

    async with route_scene(world, on_keyed=on_keyed, on_topology=on_topology) as s:
        holder.append(s)
        s.client.hold_view(await s.client.topology())  # the view that does not list fresh
        moved["view"] = True
        yield s, owned_by_in_fresh(s, "node-c")


@aio
async def test_claim_resends_once_after_not_owner_from_a_stale_view(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        stale_view_claim(world, refuse_owner=False) as (
            s,
            doc_id,
        ),
    ):
        request_id = s.client.next_request_id()
        lease = await s.client.bucket("fresh", "User").claim(
            doc_id, "Purchases", 1, CallOptions(request_id=request_id)
        )
        assert lease.id == FRESH_LEASE, "the lease the owner answered with"
        assert ids_at(s, "node-a") == [request_id], "the dialled node heard the claim once"
        assert ids_at(s, "node-c") == [request_id], (
            "the owner heard it once more, under the caller's id"
        )
        assert total(s) == 2, "two sends, and no third"


@aio
async def test_a_second_not_owner_of_a_claim_is_returned(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        stale_view_claim(world, refuse_owner=True) as (
            s,
            doc_id,
        ),
    ):
        request_id = s.client.next_request_id()
        with pytest.raises(errors.HoardDBError) as raised:
            await s.client.bucket("fresh", "User").claim(
                doc_id, "Purchases", 1, CallOptions(request_id=request_id)
            )
        refusal = refusal_of(raised.value)
        assert refusal is not None and refusal.code == "NOT_OWNER", (
            "the second refusal comes back as it came"
        )
        assert ids_at(s, "node-a") == [request_id]
        assert ids_at(s, "node-c") == [request_id]
        assert total(s) == 2, "the resend is the only one"
