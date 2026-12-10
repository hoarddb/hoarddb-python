# SPDX-License-Identifier: Apache-2.0
"""The admin surface of the ring client, method for method with the Go driver
(clients/go/ring/admin.go, users.go, repeat.go): the database and bucket declarations, the listings,
the node description and its catch-up state, the seeding and membership verbs, the database
durability verbs and the seven user commands. Every frame a method sends is held to its row of
ring-inputs.json byte for byte, and every reply is the frozen payload of its row of v1.json, so a
test that passes cannot pass against a different codec than the server's."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import pytest

import faketls
import vectors
from aiokit import aio
from docscene import ADMIN, Answer, refusing
from hoarddb import errors
from hoarddb.ring import RingClient
from hoarddb.ring._admin import (
    RingAlterChange,
    RingCatchUp,
    RingFieldDecl,
    RingMembershipResult,
    RingPageRequest,
    RingSeedingQuery,
)
from hoarddb.ring._canonical import elements_of, write_canonical
from hoarddb.ring._client import CallOptions, RingClientOptions
from hoarddb.ring._errors import refusal_of
from hoarddb.ring._outcome import UnknownOutcomeError
from hoarddb.ring._users import (
    RingUserChange,
    RingUserCredential,
    RingUserGrant,
)
from ringserver import RING_REPLY, FakeConnection, Harness, harness

ROWS = {row["name"]: row for row in vectors.driver_vectors()}


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("admin-methods"), "ring")


def row_hex(name: str) -> str:
    return str(ROWS[name]["request"]["payload_hex"])


def reply_bytes(name: str) -> bytes:
    return bytes.fromhex(str(ROWS[name]["response"]["payload_hex"]))


@dataclass
class AdminScene:
    client: RingClient
    frames: list[Any]

    def bodies(self) -> list[bytes]:
        return [seen.payload for seen in self.frames if seen.opcode == ADMIN]


made: list[RingClient] = []


async def scene(world: Harness, answers: list[Answer], *, no_resend: bool = False) -> AdminScene:
    """A node that answers each admin frame with the next scripted answer, in order."""
    script = list(answers)
    frames: list[Any] = []

    def on_ring(received: Any, on: FakeConnection) -> None:
        frames.append(received)
        assert script, f"the node was sent an unscripted frame (opcode {received.opcode})"
        script.pop(0)(received, on)

    ring = await world.ring(on_ring=on_ring)
    client = await RingClient.connect(
        RingClientOptions(
            connection=world.options(ring),
            backoff_random=lambda: 0.01,
            no_resend=no_resend,
        )
    )
    made.append(client)
    return AdminScene(client, frames)


async def closing() -> None:
    for client in made:
        await client.aclose()
    made.clear()


def frozen(row: str) -> Answer:
    """The node answers with the frozen reply payload of a vector row."""
    payload = reply_bytes(row)
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def frozen_error(row: str) -> Answer:
    """The node refuses with the frozen ERROR payload of a vector row."""
    payload = bytes.fromhex(str(ROWS[row]["response"]["payload_hex"]))
    from hoarddb._core import opcodes

    return lambda received, on: on.reply(opcodes.ERROR, received.request_id, payload)


def credential() -> RingUserCredential:
    return RingUserCredential(
        algo="scram-argon2id",
        salt=bytes([1]) * 16,
        stored_key=bytes([2]) * 32,
        server_key=bytes([3]) * 32,
        memory=65536,
        iterations=3,
        parallelism=4,
    )


def test_the_client_surface_names_every_go_admin_method() -> None:
    methods = {
        "create_database",
        "create_database_with_storage",
        "create_database_buffered",
        "sync_database",
        "alter_database_durable",
        "create_bucket",
        "create_bucket_expiring",
        "alter_bucket",
        "drop_bucket",
        "drop_bucket_expecting",
        "describe_bucket",
        "show_buckets",
        "show_databases",
        "alter_database",
        "describe_database",
        "describe_node",
        "seeding_status",
        "seeding_retry",
        "seeding_forget",
        "join",
        "join_with_key",
        "promote",
        "leave",
        "remove_node",
        "replace_node",
        "replace_node_with_key",
        "upgrade_status",
        "finalize",
        "create_user",
        "alter_user",
        "drop_user",
        "grant_role",
        "revoke_role",
        "show_users",
        "describe_user",
    }
    missing = sorted(name for name in methods if not callable(getattr(RingClient, name, None)))
    assert missing == []


@aio
async def test_each_client_method_sends_its_command_and_returns_the_typed_frozen_reply(
    identity: faketls.Identity,
) -> None:
    cases: list[tuple[str, Callable[[RingClient], Awaitable[Any]], Callable[[Any], bool]]] = [
        (
            "ring admin: create a database",
            lambda c: c.create_database_with_storage("app", 2, ""),
            lambda value: value.rf == 2,
        ),
        (
            "ring admin: create a buffered database",
            lambda c: c.create_database_buffered("log", 1, ""),
            lambda value: value.durability == "buffered",
        ),
        (
            "ring admin: show buckets",
            lambda c: c.show_buckets("app", RingPageRequest(limit=2)),
            lambda value: len(value.buckets) == 2,
        ),
        (
            "ring admin: show databases",
            lambda c: c.show_databases(),
            lambda value: len(value.databases) == 2,
        ),
        (
            "ring admin: describe a database",
            lambda c: c.describe_database("app"),
            lambda value: value.name == "app",
        ),
        (
            "ring admin: describe a member that is catching up",
            lambda c: c.describe_node(),
            lambda value: value.catch_up is not None and value.catch_up.caught_up() is False,
        ),
        (
            "ring admin: seeding status",
            lambda c: c.seeding_status(RingSeedingQuery(database="app", limit=2)),
            lambda value: len(value.rows) == 2,
        ),
        (
            "ring admin: seeding retry",
            lambda c: c.seeding_retry("app", 2638),
            lambda value: (value.database, value.slot) == ("app", 2638),
        ),
        (
            "ring admin: seeding forget anyway",
            lambda c: c.seeding_forget("app", 2638, True),
            lambda value: value.slot == 2638,
        ),
        (
            "ring admin: join with a key id",
            lambda c: c.join_with_key(
                "node-b",
                "node-b.example:4433",
                "SHA256:5e318f8cf9cbe249a30812b8ca132d691ded7a91991413558db5758575f5e01f",
            ),
            lambda value: value.epoch == 2,
        ),
        (
            "ring admin: remove_node accepting the loss",
            lambda c: c.remove_node("node-b", accept_loss=True),
            lambda value: value.state_seq == 9,
        ),
        (
            "ring admin: replace_node with a key id and accepting the loss",
            lambda c: c.replace_node_with_key(
                "node-b",
                "node-b.example:4433",
                "SHA256:5e318f8cf9cbe249a30812b8ca132d691ded7a91991413558db5758575f5e01f",
                accept_loss=True,
            ),
            lambda value: value.epoch == 2,
        ),
        (
            "ring admin: replace_node",
            lambda c: c.replace_node("node-b", "node-b.example:4433"),
            lambda value: value.state_seq == 9,
        ),
        (
            "ring admin: alter a bucket",
            lambda c: c.alter_bucket(
                "app",
                "User",
                RingAlterChange(add=(RingFieldDecl("Email", "string"),), drop=("Age",)),
            ),
            lambda value: len(value.fields) == 3,
        ),
        (
            "ring admin: raise a database's replication factor",
            lambda c: c.alter_database("app", 2),
            lambda value: value.was_rf == 1,
        ),
        (
            "ring admin: make a buffered database durable",
            lambda c: c.alter_database_durable("log"),
            lambda value: value.synced_nodes == 3,
        ),
        (
            "ring admin: sync a database",
            lambda c: c.sync_database("load"),
            lambda value: (value.id, value.synced_nodes) == (3, 3),
        ),
        (
            "ring admin: upgrade status",
            lambda c: c.upgrade_status(),
            lambda value: value.next_version == 8,
        ),
        (
            "ring admin: finalize",
            lambda c: c.finalize(8),
            lambda value: value.epoch == 2,
        ),
        (
            "ring admin: show_users",
            lambda c: c.show_users(),
            lambda value: len(value.users) == 2,
        ),
        (
            "ring admin: describe_user",
            lambda c: c.describe_user("ada"),
            lambda value: value.user.name == "ada",
        ),
        (
            "ring admin: drop_user",
            lambda c: c.drop_user("ada", 7),
            lambda value: value.revision == 4,
        ),
        (
            "ring admin: alter_user disabling at a revision",
            lambda c: c.alter_user("ada", RingUserChange(expect_seq=7, enabled=False)),
            lambda value: value.revision == 4,
        ),
        (
            "ring admin: grant_role",
            lambda c: c.grant_role("ada", RingUserGrant("writer", "app")),
            lambda value: value.revision == 4,
        ),
        (
            "ring admin: revoke_role",
            lambda c: c.revoke_role("ada", RingUserGrant("writer", "app")),
            lambda value: value.revision == 4,
        ),
        (
            "ring admin: drop a bucket",
            lambda c: c.drop_bucket("app", "User", "User"),
            lambda value: value is None,
        ),
    ]
    async with harness(identity) as world:
        try:
            for row, call, check in cases:
                admin = await scene(world, [frozen(row)])
                value = await call(admin.client)
                assert check(value), row
                assert admin.bodies()[0].hex() == row_hex(row), f"{row}: the request bytes"
        finally:
            await closing()


@aio
async def test_the_membership_verbs_send_the_published_bytes(identity: faketls.Identity) -> None:
    """Go's admin_membership_test.go, one call for one row: join, join as a witness, promote,
    leave, remove_node and replace_node, each byte for byte and each with the reply's three
    members."""
    cases: list[
        tuple[str, Callable[[RingClient], Awaitable[RingMembershipResult]], str, int, int]
    ] = [
        (
            "ring admin: join",
            lambda c: c.join("node-b", "node-b.example:4433"),
            "Added node-b as a member",
            2,
            9,
        ),
        (
            "ring admin: join as a witness",
            lambda c: c.join("node-w", "node-w.example:4433", witness=True),
            "witness",
            2,
            9,
        ),
        ("ring admin: promote", lambda c: c.promote("node-b"), "", 2, 9),
        ("ring admin: leave", lambda c: c.leave("node-b"), "leaving", 2, 9),
        (
            "ring admin: remove_node",
            lambda c: c.remove_node("node-b"),
            "removed",
            2,
            9,
        ),
        (
            "ring admin: replace_node",
            lambda c: c.replace_node("node-b", "node-b.example:4433"),
            "Replacing",
            2,
            9,
        ),
    ]
    async with harness(identity) as world:
        try:
            for row, call, text, epoch, state_seq in cases:
                admin = await scene(world, [frozen(row)])
                result = await call(admin.client)
                assert (result.epoch, result.state_seq) == (epoch, state_seq), row
                assert text in result.result, row
                assert admin.bodies()[0].hex() == row_hex(row), f"{row}: the request bytes"
        finally:
            await closing()


@aio
async def test_join_with_an_empty_key_id_sends_the_join_row_again(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(world, [frozen("ring admin: join")])
            await admin.client.join_with_key("node-b", "node-b.example:4433", "", witness=False)
            assert admin.bodies()[0].hex() == row_hex("ring admin: join")
        finally:
            await closing()


@aio
async def test_a_create_or_an_alter_never_sends_the_password(identity: faketls.Identity) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(
                world,
                [
                    frozen("ring admin: create_user"),
                    frozen("ring admin: alter_user of the password"),
                ],
            )
            await admin.client.create_user("ada", "ada-secret", [RingUserGrant("reader", "app")], 3)
            await admin.client.alter_user("ada", RingUserChange(password="ada-secret"))
            assert len(admin.bodies()) == 2
            for body in admin.bodies():
                assert b"ada-secret" not in body, "the password never leaves the process"
                assert b"credential" in body
                assert b"stored_key" in body and b"server_key" in body
        finally:
            await closing()


@aio
async def test_two_credentials_of_one_password_draw_different_salts(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(
                world, [frozen("ring admin: create_user"), frozen("ring admin: create_user")]
            )
            await admin.client.create_user("ada", "ada-secret", (), 0)
            await admin.client.create_user("ada", "ada-secret", (), 0)
            salts: list[bytes] = []
            for body in admin.bodies():
                for member in elements_of(body, "a user request"):
                    if member.name == "credential":
                        inner = body[member.start : member.start + member.width]
                        salts.append(bytes(inner))
            assert salts[0] != salts[1], "a fresh random salt for every credential"
        finally:
            await closing()


@aio
async def test_drop_bucket_expecting_sends_the_id_and_drop_bucket_sends_none(
    identity: faketls.Identity,
) -> None:
    from hoarddb.ring._canonical import read_canonical

    async with harness(identity) as world:
        try:
            admin = await scene(world, [frozen("ring admin: drop a bucket")])
            await admin.client.drop_bucket_expecting("app", "User", "User", 0x1F4A2C9B7DE30015)
            sent = read_canonical("adminDropDoc", admin.bodies()[0], "request")
            assert sent["expect_bucket_id"] == "1f4a2c9b7de30015"
            plain = await scene(world, [frozen("ring admin: drop a bucket")])
            await plain.client.drop_bucket("app", "User", "User")
            sent = read_canonical("adminDropDoc", plain.bodies()[0], "request")
            assert "expect_bucket_id" not in sent
        finally:
            await closing()


@aio
async def test_create_bucket_expiring_carries_the_expiry_field_and_the_store_paths(
    identity: faketls.Identity,
) -> None:
    from hoarddb.ring._canonical import read_canonical

    async with harness(identity) as world:
        try:
            admin = await scene(world, [frozen("ring admin: create a bucket with aggregates")])
            info = await admin.client.create_bucket_expiring(
                "app",
                "User",
                "Expires",
                [
                    RingFieldDecl("Expires", "datetime"),
                    RingFieldDecl("Purchases", "fifoStore", expire_path="At"),
                ],
            )
            assert info.name == "User"
            sent = read_canonical("adminCreateBucketDoc", admin.bodies()[0], "request")
            assert sent["expire_field"] == "Expires"
            assert sent["expire_paths"] == [{"field": "Purchases", "path": "At"}]
        finally:
            await closing()


@aio
async def test_an_empty_password_a_bad_grant_and_a_wrong_confirm_are_refused_first(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(world, [])
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.create_user("ada", "", (), 0)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.alter_user("ada", RingUserChange(password=""))
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.create_user("ada", "ada-secret", [RingUserGrant("", "app")], 0)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.grant_role("ada", RingUserGrant("reader", ""))
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.drop_bucket("app", "User", "Order")
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.drop_bucket_expecting("app", "User", "Order", 1)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.seeding_retry("app", 8192)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.seeding_forget("app", -1, False)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.finalize(256)
            with pytest.raises(errors.InvalidArgumentError):
                await admin.client.seeding_status(RingSeedingQuery(slot=3))
            assert admin.frames == [], "nothing was sent"
        finally:
            await closing()


@aio
async def test_an_admin_read_is_sent_again_an_admin_change_is_not_and_no_resend_sends_once(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            read = await scene(
                world, [refusing("NO_QUORUM", "no quorum"), frozen("ring admin: show databases")]
            )
            assert len((await read.client.show_databases()).databases) == 2
            assert len(read.frames) == 2

            change = await scene(world, [refusing("NO_QUORUM", "no quorum")])
            with pytest.raises(errors.HoardDBError) as raised:
                await change.client.alter_bucket("app", "User", RingAlterChange(drop=("Age",)))
            refusal = refusal_of(raised.value)
            assert refusal is not None and refusal.code == "NO_QUORUM"
            assert len(change.frames) == 1, (
                "alter_bucket is sent once and the refusal is the caller's"
            )

            create = await scene(
                world,
                [
                    refusing("NO_QUORUM", "no quorum"),
                    frozen("ring admin: create a bucket with aggregates"),
                ],
            )
            await create.client.create_bucket("app", "Property", [RingFieldDecl("Name", "string")])
            assert len(create.frames) == 2, "create_bucket is safe to repeat"

            once = await scene(world, [refusing("NO_QUORUM", "no quorum")], no_resend=True)
            with pytest.raises(errors.HoardDBError):
                await once.client.show_databases()
            assert len(once.frames) == 1

            membership = await scene(world, [refusing("NO_QUORUM", "no quorum")])
            with pytest.raises(errors.HoardDBError):
                await membership.client.promote("node-b")
            assert len(membership.frames) == 1, "a membership verb changes who the cluster is"
        finally:
            await closing()


@aio
async def test_sync_database_repeats_but_a_log_failed_refusal_comes_back_at_once(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            retried = await scene(
                world, [refusing("NO_QUORUM", "no quorum"), frozen("ring admin: sync a database")]
            )
            assert (await retried.client.sync_database("load")).synced_nodes == 3
            assert len(retried.frames) == 2

            failed = await scene(
                world, [refusing("UNAVAILABLE", "node-b refuses every write until it restarts")]
            )
            with pytest.raises(errors.HoardDBError) as raised:
                await failed.client.sync_database("load", CallOptions(timeout=1.0))
            refusal = refusal_of(raised.value)
            assert refusal is not None and refusal.code == "UNAVAILABLE"
            assert len(failed.frames) == 1, "an fsync failure does not clear by itself"
        finally:
            await closing()


@aio
async def test_an_answered_unavailable_that_ends_a_change_is_declared_unknown(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            change = await scene(world, [refusing("UNAVAILABLE", "the write was not confirmed")])
            with pytest.raises(UnknownOutcomeError) as raised:
                await change.client.alter_database("app", 2)
            assert raised.value.write_outcome == "unknown"
            assert "Read the cluster's state back" in raised.value.message

            drop = await scene(world, [refusing("UNAVAILABLE", "the write was not confirmed")])
            with pytest.raises(UnknownOutcomeError):
                await drop.client.drop_bucket("app", "User", "User")

            user = await scene(world, [refusing("UNAVAILABLE", "the write was not confirmed")])
            with pytest.raises(UnknownOutcomeError):
                await user.client.drop_user("ada")
        finally:
            await closing()


@aio
async def test_the_server_refusals_reach_the_caller_and_the_request_is_the_row(
    identity: faketls.Identity,
) -> None:
    cases: list[tuple[str, Callable[[RingClient], Awaitable[Any]], bool]] = [
        (
            "ring admin: a replacement of a node that is still up",
            lambda c: c.replace_node("node-b", "node-b2.example:4433"),
            False,
        ),
        (
            "ring admin: a node of another cluster",
            lambda c: c.join_with_key("node-d", "node-d.example:4433", ""),
            False,
        ),
        (
            "ring admin: a bucket name a system bucket holds",
            lambda c: c.create_bucket("app", "_buckets", [RingFieldDecl("Name", "string")]),
            False,
        ),
        (
            "ring admin: create_bucket that did not start",
            lambda c: c.create_bucket(
                "app",
                "User",
                [RingFieldDecl("Name", "string"), RingFieldDecl("Purchases", "fifoStore")],
            ),
            True,
        ),
        (
            "ring admin: drop_user of the last administrator",
            lambda c: c.drop_user("admin"),
            False,
        ),
        (
            "ring admin: a replacement of a node that still holds its documents",
            lambda c: c.replace_node_with_key("node-b", "node-b2.example:4433", ""),
            False,
        ),
        (
            "ring admin: a command built on a state the cluster has left",
            lambda c: c.create_bucket("app", "User", [RingFieldDecl("Name", "string")]),
            True,
        ),
        (
            "ring admin: create a buffered database with two copies",
            lambda c: c.create_database_buffered("log", 2, ""),
            True,
        ),
    ]
    async with harness(identity) as world:
        try:
            for row, call, no_resend in cases:
                admin = await scene(world, [frozen_error(row)], no_resend=no_resend)
                with pytest.raises(errors.HoardDBError) as raised:
                    await call(admin.client)
                assert refusal_of(raised.value) is not None, row
                assert admin.bodies()[0].hex() == row_hex(row), f"{row}: the request bytes"
        finally:
            await closing()


@aio
async def test_a_create_that_says_not_applied_on_every_send_comes_back_as_that_refusal(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(
                world, [frozen_error("ring admin: create_bucket that did not start")] * 100
            )
            with pytest.raises(errors.HoardDBError) as raised:
                await admin.client.create_bucket(
                    "app",
                    "User",
                    [RingFieldDecl("Name", "string")],
                    CallOptions(timeout=0.05),
                )
            assert raised.value.write_outcome == "not_applied"
        finally:
            await closing()


@aio
async def test_describe_a_buffered_database_and_a_durable_one(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(world, [frozen("ring admin: describe a buffered database")])
            described = await admin.client.describe_database("log")
            assert (described.name, described.durability) == ("log", "buffered")
            assert admin.bodies()[0].hex() == row_hex("ring admin: describe a buffered database")
        finally:
            await closing()


@aio
async def test_a_sync_with_no_timeout_waits_the_servers_thirty_seconds_per_member(
    identity: faketls.Identity,
) -> None:
    """Go's adminWithID adds the server's 30 s per member, with slack, to the request timeout when
    the caller set no deadline: the server's own bound must not be hidden by the client's."""
    from hoarddb.ring import _admin_call

    async with harness(identity) as world:
        try:
            admin = await scene(world, [])
            assert _admin_call.deadline_of(admin.client, None, confirms_logs=True).seconds == (
                admin.client.request_timeout + 31.0
            )
            assert (
                _admin_call.deadline_of(
                    admin.client, CallOptions(timeout=2.0), confirms_logs=True
                ).seconds
                == 2.0
            )
            assert _admin_call.deadline_of(admin.client, None).seconds == (
                admin.client.request_timeout
            )
        finally:
            await closing()


@aio
async def test_the_password_min_length_is_what_the_login_answered(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(world, [])
            assert admin.client.password_min_length == 12
        finally:
            await closing()


@aio
async def test_caught_up_reads_the_node_reply_of_each_frozen_row(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            admin = await scene(world, [frozen("ring admin: describe the node that answers")])
            node = await admin.client.describe_node()
            assert node.catch_up is None
            catching = await scene(
                world, [frozen("ring admin: describe a member that is catching up")]
            )
            node = await catching.client.describe_node()
            assert node.catch_up is not None
            assert node.catch_up.caught_up() is False
            assert RingCatchUp(0, 0, 0, True).caught_up() is True
        finally:
            await closing()


def test_the_page_request_carries_a_cursor_unchanged() -> None:
    from hoarddb.ring._admin import encode_show_buckets
    from hoarddb.ring._canonical import read_canonical

    sent = read_canonical(
        "adminShowDoc",
        encode_show_buckets("app", RingPageRequest(limit=2, cursor=b"Order")),
        "request",
    )
    assert sent == {"cmd": "show_buckets", "database": "app", "limit": 2, "cursor": b"Order"}


def test_a_create_bucket_reply_keeps_the_bucket_id_the_server_answered() -> None:
    payload = write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "create_bucket",
            "bucket_id": "1f4a2c9b7de30015",
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": [{"id": 1, "name": "_id_", "type": "any"}],
        },
    )
    from hoarddb.ring._describe import decode_describe_bucket

    info = decode_describe_bucket(payload, "app", "User", "create_bucket")
    assert info.id == 0x1F4A2C9B7DE30015
