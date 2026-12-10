# SPDX-License-Identifier: Apache-2.0
"""The background work of a client that holds a view (unit 8): locally-dead members are redialled
every 5 s, the topology is polled every 2 min with the numbers held, and a refusal that says the
view is old asks for a fetch at once, though never more often than once per redial period. The Go
driver's watch is the reference. The periods are shortened here; the defaults are pinned by the
first test. There is one background task, and ``close`` cancels it and ``aclose`` awaits it: the
tests that Node wrote about unref'd timers are the tests that no task or timer is left. Node's
ring-watch tests, one for one."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

import faketls
from aiokit import aio
from clusterrig import Cluster, ClusterMember, start_cluster
from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import RingClient, RingClientOptions
from hoarddb.ring._connection import TooManyConnectionsError
from hoarddb.ring._constants import CODES, OPCODE, READ_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._errors import RingError, ring_error_of
from hoarddb.ring._keyed import RingKeyedRequest, RingRead
from hoarddb.ring._primitives import Prologue, encode_string_id
from hoarddb.ring._watch import (
    DEAD_REDIAL_EVERY,
    TOPOLOGY_POLL_EVERY,
    Background,
    BackgroundOptions,
    stale_view,
)
from poolrig import pending_timers, rig
from ringserver import RING_REPLY, FakeConnection, Harness, harness, until

ADMIN = OPCODE["OpRingAdmin"]


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-watch-id"), "ring")


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


def new_id() -> bytes:
    return frame.new_request_id()


async def connect_to(
    world: Harness, cluster: Cluster, member_id: str = "a", **settings: Any
) -> RingClient:
    member = cluster.by_id(member_id)
    options = RingClientOptions(
        connection=world.options(member.ring), backoff_random=lambda: 0.01, **settings
    )
    return await RingClient.connect(options)


async def holding(world: Harness, cluster: Cluster, **settings: Any) -> RingClient:
    """A client that holds the cluster's view, as the routing of unit 11 will make it."""
    client = await connect_to(world, cluster, **settings)
    client.hold_view(await client.topology())
    return client


# ---- the numbers and the shape -----------------------------------------------------------------


def test_the_defaults_are_the_go_drivers_a_dead_member_every_5_s_and_the_view_every_2_min() -> None:
    assert DEAD_REDIAL_EVERY == 5.0
    assert TOPOLOGY_POLL_EVERY == 120.0


def test_stale_view_is_not_owner_and_stale_epoch_and_no_other_refusal() -> None:
    def refusal(name: str) -> RingError:
        return ring_error_of(message="moved", ring_code=code_of(name), operation="keyed")

    assert stale_view(refusal("NOT_OWNER")) is True
    assert stale_view(refusal("STALE_EPOCH")) is True
    # a lapsed lease wakes the refresh from the retry loop, not from here
    assert stale_view(refusal("LEASE_LAPSED")) is False
    assert stale_view(refusal("NOT_FOUND")) is False
    assert stale_view(OSError("socket")) is False
    assert stale_view(None) is False


# ---- the background itself ---------------------------------------------------------------------


class Counts:
    def __init__(self) -> None:
        self.redial = 0
        self.poll = 0

    def background(self, redial_every: float, poll_every: float) -> Background:
        async def redial() -> None:
            self.redial += 1

        async def poll() -> None:
            self.poll += 1

        return Background(BackgroundOptions(redial_every, poll_every, redial, poll))


@aio
async def test_the_background_redials_every_redial_period_and_polls_every_poll_period() -> None:
    counts = Counts()
    background = counts.background(0.02, 0.1)
    background.start()
    await asyncio.sleep(0.33)
    await background.astop()
    assert 8 <= counts.redial <= 17, f"{counts.redial} redials in 330 ms of a 20 ms period"
    assert 2 <= counts.poll <= 4, f"{counts.poll} polls in 330 ms of a 100 ms period"


@aio
async def test_a_wake_polls_at_once_and_the_next_wake_within_a_redial_period_waits() -> None:
    counts = Counts()
    background = counts.background(0.25, 60)
    background.start()
    background.wake()
    await until(lambda: counts.poll == 1, "the first wake to poll", 0.1)
    background.wake()
    await asyncio.sleep(0.12)
    assert counts.poll == 1, "a second wake inside the redial period does not poll again"
    await until(lambda: counts.poll == 2, "the second wake to be served at the next tick", 1.0)
    await background.astop()


@aio
async def test_a_slow_round_is_never_overlapped_and_stop_ends_the_work_for_good() -> None:
    running = 0
    overlapped = False
    rounds = 0

    async def redial() -> None:
        return None

    async def poll() -> None:
        nonlocal running, overlapped, rounds
        running += 1
        overlapped = overlapped or running > 1
        rounds += 1
        await asyncio.sleep(0.04)
        running -= 1

    background = Background(BackgroundOptions(0.01, 0.01, redial, poll))
    background.start()
    background.start()  # twice is one background
    await asyncio.sleep(0.2)
    await background.astop()
    seen = rounds
    assert seen >= 3, f"{seen} rounds in 200 ms of a 10 ms period: the background did not run"
    assert overlapped is False
    await asyncio.sleep(0.12)
    assert rounds == seen, "nothing runs after stop"
    background.stop()  # twice is safe
    background.wake()
    await asyncio.sleep(0.02)
    assert rounds == seen, "a wake after stop does nothing"


@aio
async def test_a_running_background_is_one_task_and_a_stopped_one_is_none() -> None:
    before = len(asyncio.all_tasks())
    background = Counts().background(0.01, 0.02)
    assert not background.started
    background.start()
    assert background.started
    assert len(asyncio.all_tasks()) == before + 1, "one task, and no timer of its own"
    background.stop()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert len(asyncio.all_tasks()) == before, "cancelled, not just idle"
    assert not background.running


@aio
async def test_stop_while_a_round_is_running_cancels_it_and_astop_waits_for_it() -> None:
    entered = asyncio.Event()
    cancelled = False

    async def redial() -> None:
        nonlocal cancelled
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    async def poll() -> None:
        return None

    background = Background(BackgroundOptions(0.01, 0.01, redial, poll))
    background.start()
    await asyncio.wait_for(entered.wait(), 1)
    await background.astop()
    assert cancelled
    assert not background.running


# ---- the view and the client -------------------------------------------------------------------


@aio
async def test_a_client_that_never_holds_a_view_starts_no_background_and_no_timer(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a"])
        client = await connect_to(world, cluster)
        try:
            assert client.background.started is False
            assert client.view is None
        finally:
            await client.aclose()


@aio
async def test_holding_a_view_makes_one_pool_per_member_dials_nothing_and_starts_the_background(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b", "c"])
        client = await connect_to(world, cluster, poll_every=60, redial_every=60)
        try:
            topology = await client.topology()
            assert [member.id for member in topology.members] == ["a", "b", "c"]
            client.hold_view(topology)
            view = client.view
            assert view is not None
            assert view.topology is topology
            assert sorted(view.pools) == ["a", "b", "c"]
            assert view.pools["a"] is client.home_pool, "the dialled address shares its pool"
            assert cluster.by_id("b").ring.logins.count == 0, "no member is dialled yet"
            assert cluster.by_id("c").ring.logins.count == 0
            assert client.background.started is True
            client.hold_view(topology)
            assert client.view is not None
            assert client.view.pools["b"] is view.pools["b"], "a second view keeps the pool"
        finally:
            await client.aclose()


@aio
async def test_the_view_is_polled_with_the_numbers_held_and_unchanged_keeps_the_same_view(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"])
        client = await holding(world, cluster, poll_every=0.04, redial_every=0.04)
        try:
            assert client.view is not None
            held = client.view.topology
            await until(lambda: len(cluster.by_id("a").asked) >= 3, "two polls after the first")
            asked = cluster.by_id("a").asked[1:]
            assert asked == [(4, 9)] * len(asked), "every poll carries the numbers of the view held"
            assert client.view is not None
            assert client.view.topology is held, "unchanged keeps the object"
        finally:
            await client.aclose()


@aio
async def test_a_changed_view_replaces_the_held_one_and_a_new_member_gets_a_pool(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b", "c"])
        cluster.view.listed = ["a", "b"]
        client = await holding(world, cluster, poll_every=0.04, redial_every=0.04)
        try:
            assert client.view is not None
            assert sorted(client.view.pools) == ["a", "b"]
            cluster.view.listed = ["a", "b", "c"]
            cluster.view.epoch = 5
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the poll to fetch the new view",
            )
            assert sorted(client.view.pools) == ["a", "b", "c"]
        finally:
            await client.aclose()


@aio
async def test_an_older_view_does_not_replace_the_held_one(identity: faketls.Identity) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"])
        client = await holding(world, cluster, poll_every=0.03, redial_every=0.03)
        try:
            assert client.view is not None
            held = client.view.topology
            cluster.view.epoch = 3
            asked = len(cluster.by_id("a").asked)
            await until(lambda: len(cluster.by_id("a").asked) >= asked + 2, "two older answers")
            assert client.view.topology is held
            assert client.view.topology.epoch == 4
        finally:
            await client.aclose()


@aio
async def test_the_same_epoch_with_a_higher_state_sequence_is_newer_and_a_lower_one_older(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"])
        client = await holding(world, cluster, poll_every=0.03, redial_every=0.03)
        try:
            cluster.view.state_seq = 8
            asked = len(cluster.by_id("a").asked)
            await until(lambda: len(cluster.by_id("a").asked) >= asked + 2, "two lower answers")
            assert client.view is not None
            assert client.view.topology.state_seq == 9
            cluster.view.state_seq = 10
            await until(
                lambda: client.view is not None and client.view.topology.state_seq == 10,
                "the higher state sequence to be taken",
            )
        finally:
            await client.aclose()


@aio
async def test_a_wake_fetches_the_view_at_once_and_a_second_wake_inside_the_period_waits(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"])
        client = await holding(world, cluster, poll_every=60, redial_every=0.3)
        try:
            cluster.view.epoch = 5
            client.wake_refresh()
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the wake to fetch the view",
                0.15,
            )
            cluster.view.epoch = 6
            client.wake_refresh()
            await asyncio.sleep(0.12)
            assert client.view is not None
            assert client.view.topology.epoch == 5, "one fetch per period is enough"
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 6,
                "the next tick to serve the second wake",
                2.0,
            )
        finally:
            await client.aclose()


@aio
async def test_the_poll_asks_another_member_when_the_dialled_node_cannot_be_reached(
    identity: faketls.Identity,
) -> None:
    refusing_home = {"on": False}

    def on_login(member: ClusterMember, received: frame.Frame, on: FakeConnection, n: int) -> bool:
        if member.id != "a" or not refusing_home["on"]:
            return False
        on.destroy()
        return True

    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b", "c"], on_login=on_login)
        client = await holding(world, cluster, poll_every=0.03, redial_every=60)
        try:
            refusing_home["on"] = True
            cluster.by_id("a").ring.server.connections[0].destroy()
            await until(lambda: not client.home_pool.links[0].up, "the home connection to end")
            with pytest.raises(errors.HoardDBError):
                await client.home_pool.roundtrip(ADMIN, b"\x01", new_id(), timeout=0.5)
            assert client.home_pool.status == "dead"
            before = len(cluster.by_id("a").asked)
            await until(lambda: len(cluster.by_id("b").asked) >= 1, "the poll to ask member b")
            assert len(cluster.by_id("a").asked) == before, "the dead dialled node is not asked"
            assert len(cluster.by_id("c").asked) == 0, "only the smallest reachable id is"
        finally:
            await client.aclose()


def echo(member: ClusterMember, received: frame.Frame, on: FakeConnection) -> None:
    on.reply(RING_REPLY, received.request_id, received.payload)


@aio
async def test_a_dead_member_is_redialled_in_the_background_and_used_again(
    identity: faketls.Identity,
) -> None:
    flaky = {"refuse": False}

    def on_login(member: ClusterMember, received: frame.Frame, on: FakeConnection, n: int) -> bool:
        if member.id != "b" or not flaky["refuse"]:
            return False
        on.destroy()
        return True

    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"], on_ring=echo, on_login=on_login)
        client = await holding(world, cluster, poll_every=60, redial_every=0.03)
        try:
            assert client.view is not None
            member_b = client.view.pools["b"]
            flaky["refuse"] = True
            with pytest.raises(errors.HoardDBError):
                await member_b.roundtrip(ADMIN, b"\x01", new_id(), timeout=0.5)
            assert member_b.status == "dead"
            flaky["refuse"] = False
            await until(
                lambda: member_b.status == "reachable", "the background to find the member", 3.0
            )
            assert member_b.open_links() == 1, "the redial left a connection up"
        finally:
            await client.aclose()


@aio
async def test_a_member_at_its_cap_is_redialled_too_but_only_when_its_slot_hold_is_over(
    identity: faketls.Identity,
) -> None:
    def on_login(member: ClusterMember, received: frame.Frame, on: FakeConnection, n: int) -> bool:
        if member.id != "b":
            return False
        on.reply_doc(
            opcodes.ERROR,
            received.request_id,
            {"code": 0x0D, "message": "connection limit reached; retry shortly"},
        )
        return True

    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"], on_login=on_login)
        client = await holding(world, cluster, poll_every=60, redial_every=0.02)
        try:
            assert client.view is not None
            member_b = client.view.pools["b"]
            with pytest.raises(TooManyConnectionsError):
                await member_b.roundtrip(ADMIN, b"\x01", new_id(), timeout=0.5)
            assert member_b.status == "capped"
            logins = cluster.by_id("b").ring.logins.count
            await asyncio.sleep(0.15)
            assert cluster.by_id("b").ring.logins.count == logins, "held for 30 s: nothing asked"
        finally:
            await client.aclose()


@aio
async def test_the_pool_of_a_member_that_left_is_retired_and_the_dialled_nodes_pool_is_kept(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b", "c"], on_ring=echo)
        client = await holding(world, cluster, poll_every=60, redial_every=0.15)
        try:
            assert client.view is not None
            member_b = client.view.pools["b"]
            await member_b.roundtrip(ADMIN, b"\x01", new_id())
            assert len(cluster.by_id("b").ring.server.connections) == 1
            cluster.view.listed = ["b", "c"]
            cluster.view.epoch = 5
            client.wake_refresh()
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the view without member a",
            )
            assert sorted(client.view.pools) == ["b", "c"]
            assert client.pool_for(cluster.by_id("a").address) is client.home_pool
            cluster.view.listed = ["c"]
            cluster.view.epoch = 6
            client.wake_refresh()
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 6,
                "the view without member b",
                2.0,
            )
            await until(
                lambda: all(c.closed for c in cluster.by_id("b").ring.server.connections),
                "member b's sockets to close",
            )
            with pytest.raises(errors.HoardDBError, match="left the cluster") as gone:
                await member_b.roundtrip(ADMIN, b"\x01", new_id())
            assert gone.value.write_outcome == "not_applied"
            assert client.pool_for(cluster.by_id("b").address) is not member_b, "a fresh pool"
        finally:
            await client.aclose()


# ---- the refusals that ask for a fetch ---------------------------------------------------------


def describe_payload() -> bytes:
    return write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": "1f4a2c9b7de30015",
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": [
                {"id": 1, "name": "_id_", "type": "any"},
                {"id": 2, "name": "Name", "type": "string"},
            ],
        },
    )


def refusal_frame(code: str, message: str) -> Any:
    def send(received: frame.Frame, on: FakeConnection) -> None:
        on.reply_doc(
            opcodes.ERROR, received.request_id, {"code": code_of(code), "message": message}
        )

    return send


def get_request(info: RingBucketInfo) -> RingKeyedRequest:
    return RingKeyedRequest(
        Prologue(epoch=0, state_seq=0, deadline_ms=0),
        read=RingRead(
            info.id,
            info.decl_version,
            info.schema_version_seen,
            encode_string_id("ada"),
            klass=READ_CLASS["RingClassGet"],
        ),
    )


async def keyed_against(world: Harness, answers: list[Any]) -> tuple[Cluster, RingClient]:
    def on_ring(member: ClusterMember, received: frame.Frame, on: FakeConnection) -> None:
        # A keyed call goes to its owner, which may be either member: both answer from the one
        # script.
        if received.opcode == ADMIN:
            on.reply(RING_REPLY, received.request_id, describe_payload())
        elif answers:
            answers.pop(0)(received, on)
        else:
            on.reply(
                RING_REPLY, received.request_id, write_canonical("RingReplyDoc", {"found": True})
            )

    cluster = await start_cluster(world, ["a", "b"], on_ring=on_ring)
    client = await holding(world, cluster, poll_every=60, redial_every=0.02)
    return cluster, client


@aio
async def test_a_not_owner_answer_to_a_keyed_call_asks_for_a_fetch_at_once(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster, client = await keyed_against(world, [refusal_frame("NOT_OWNER", "not the owner")])
        try:
            cluster.view.epoch = 5
            with pytest.raises(RingError) as refused:
                await client.bucket("app", "User").keyed(None, get_request)
            assert refused.value.code == "NOT_OWNER"
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the refusal to wake a fetch",
                0.5,
            )
        finally:
            await client.aclose()


@aio
async def test_a_stale_epoch_answer_to_a_keyed_call_asks_for_a_fetch_at_once(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster, client = await keyed_against(world, [refusal_frame("STALE_EPOCH", "epoch moved")])
        try:
            cluster.view.epoch = 5
            with pytest.raises(RingError) as refused:
                await client.bucket("app", "User").keyed(None, get_request)
            assert refused.value.code == "STALE_EPOCH"
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the refusal to wake a fetch",
                0.5,
            )
        finally:
            await client.aclose()


@aio
async def test_a_lease_lapsed_answer_asks_for_a_fetch_too(identity: faketls.Identity) -> None:
    async with harness(identity) as world:
        cluster, client = await keyed_against(
            world, [refusal_frame("LEASE_LAPSED", "the lease lapsed")]
        )
        try:
            cluster.view.epoch = 5
            await client.bucket("app", "User").keyed(None, get_request)  # sent again, answered
            await until(
                lambda: client.view is not None and client.view.topology.epoch == 5,
                "the refusal to wake a fetch",
                0.5,
            )
        finally:
            await client.aclose()


@aio
async def test_a_refusal_that_says_nothing_of_the_view_asks_for_no_fetch(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster, client = await keyed_against(world, [refusal_frame("NOT_FOUND", "no document")])
        try:
            cluster.view.epoch = 5
            with pytest.raises(RingError):
                await client.bucket("app", "User").keyed(None, get_request)
            await asyncio.sleep(0.12)
            assert client.view is not None
            assert client.view.topology.epoch == 4
        finally:
            await client.aclose()


# ---- close -------------------------------------------------------------------------------------


@aio
async def test_close_stops_the_background_no_poll_no_redial_and_no_timer_or_task(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        cluster = await start_cluster(world, ["a", "b"])
        baseline = pending_timers()
        client = await holding(world, cluster, poll_every=0.02, redial_every=0.02)
        await until(lambda: len(cluster.by_id("a").asked) >= 3, "the background to poll")
        assert client.background.running
        await client.aclose()
        assert not client.background.running, "the task is cancelled, not just idle"
        seen = cluster.asked_total()
        await asyncio.sleep(0.12)
        assert cluster.asked_total() == seen, "no poll after close"
        assert pending_timers() <= baseline, "no timer outlives close"
        assert client.view is not None
        with pytest.raises(errors.ClientClosedError):
            await client.view.pools["b"].roundtrip(ADMIN, b"\x01", new_id())


@aio
async def test_a_call_waiting_out_a_held_slot_is_ended_by_close_and_leaves_no_timer(
    identity: faketls.Identity,
) -> None:
    def on_login(received: frame.Frame, on: FakeConnection, number: int) -> bool:
        on.reply_doc(
            opcodes.ERROR,
            received.request_id,
            {"code": 0x0D, "message": "connection limit reached; retry shortly"},
        )
        return True

    baseline = pending_timers()
    async with harness(identity) as world, rig(world, size=1, on_login=on_login) as scene:
        with pytest.raises(errors.HoardDBError):
            await scene.pool.roundtrip(ADMIN, b"\x01", new_id(), timeout=1)
        waiting = asyncio.ensure_future(scene.pool.roundtrip(ADMIN, b"\x01", new_id(), timeout=60))
        await asyncio.sleep(0.04)
        assert pending_timers() > baseline, "the wait for the next redial is a timer"
        await scene.pool.aclose()
        assert isinstance((await asyncio.gather(waiting, return_exceptions=True))[0], Exception)
        await asyncio.sleep(0.01)
        assert pending_timers() <= baseline
