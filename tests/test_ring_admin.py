# SPDX-License-Identifier: Apache-2.0
"""create_database and create_bucket (unit 13): the bodies are the frozen rows of the corpus byte
for byte; the client sends them, reads the answers, keeps the bucket's header (so the first call on
it needs no describe), and treats an existing database as the caller asked. ``dial`` opens a client
from an address, an account and a fingerprint, running the real login derivation against a node that
runs it too. Node's ring-admin tests, one for one."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

import faketls
import vectors
from aiokit import aio
from docscene import ADMIN, KEYED, TOPOLOGY, Answer, refusing
from fakescram import PASSWORD, FakeScramNode, salt_of
from hoarddb import errors
from hoarddb._bson import deserialize
from hoarddb._core import frame, opcodes
from hoarddb.ring import RingClient, RingDatabaseInfo, RingFieldDecl
from hoarddb.ring._admin import encode_create_bucket, encode_create_database
from hoarddb.ring._argon2 import derive_salted_password
from hoarddb.ring._canonical import read_canonical, write_canonical
from hoarddb.ring._client import CallOptions, RingClientOptions
from hoarddb.ring._errors import refusal_of
from hoarddb.ring._outcome import UnknownOutcomeError
from ringserver import RING_REPLY, FakeConnection, Harness, harness

ROWS = {row["name"]: row for row in vectors.driver_vectors()}


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("admin-id"), "ring")


def row_hex(name: str) -> str:
    return str(ROWS[name]["request"]["payload_hex"])


def test_create_database_writes_the_frozen_row_with_the_factor_only_when_given() -> None:
    assert encode_create_database("app", 2).hex() == row_hex("ring admin: create a database")
    assert encode_create_database("app").hex() != row_hex("ring admin: create a database")
    assert encode_create_database("app", 0) == encode_create_database("app"), (
        "a factor of 0 is left to the server, as the Go driver sends it"
    )


def test_create_bucket_writes_the_frozen_row() -> None:
    body = encode_create_bucket("app", "User", [RingFieldDecl("Name", "string")])
    assert body.hex() == row_hex("ring admin: a bucket that already exists")


def test_an_empty_database_name_and_a_factor_that_is_not_a_whole_number_are_refused() -> None:
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("")
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("app", 1.5)  # type: ignore[arg-type]
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("app", -1)
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_bucket("app", "", [])


@dataclass
class AdminScene:
    client: RingClient
    frames: list[frame.Frame]

    def describes(self) -> int:
        return sum(
            1
            for seen in self.frames
            if seen.opcode == ADMIN and deserialize(seen.payload)["cmd"] == "describe_bucket"
        )

    def admin_bodies(self) -> list[bytes]:
        return [seen.payload for seen in self.frames if seen.opcode == ADMIN]


async def scene(
    world: Harness, admin: list[Answer], keyed: list[Answer] | None = None
) -> AdminScene:
    """A node that answers each admin frame from a script, in order, and a client dialled at it."""
    admin_script = list(admin)
    keyed_script = list(keyed or [])
    frames: list[frame.Frame] = []

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        if received.opcode == TOPOLOGY:
            refusing("INVALID_ARGUMENT", "this scene serves no topology")(received, on)
            return
        frames.append(received)
        script = admin_script if received.opcode == ADMIN else keyed_script
        assert script, f"the node was sent an unscripted frame (opcode {received.opcode})"
        script.pop(0)(received, on)

    ring = await world.ring(on_ring=on_ring)
    client = await RingClient.connect(
        RingClientOptions(connection=world.options(ring), backoff_random=lambda: 0.01)
    )
    made.append(client)
    return AdminScene(client, frames)


made: list[RingClient] = []


def admin_reply(members: dict[str, Any], document: str) -> Answer:
    payload = write_canonical(document, members)
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def created() -> Answer:
    return admin_reply(
        {"cmd": "create_database", "database_id": 7, "rf": 2, "storage": "disk"},
        "adminDatabaseReplyDoc",
    )


def error_row(name: str) -> Answer:
    """The node answers with the ERROR payload of a frozen vector row, byte for byte."""
    payload = bytes.fromhex(str(ROWS[name]["response"]["payload_hex"]))
    return lambda received, on: on.reply(opcodes.ERROR, received.request_id, payload)


def bucket_created() -> Answer:
    return admin_reply(
        {
            "cmd": "create_bucket",
            "bucket_id": "1f4a2c9b7de30015",
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": [
                {"id": 1, "name": "_id_", "type": "any"},
                {"id": 2, "name": "Name", "type": "string"},
                {"id": 3, "name": "Purchases", "type": "fifoStore"},
            ],
        },
        "adminBucketReplyDoc",
    )


async def closing() -> None:
    for client in made:
        await client.aclose()
    made.clear()


@aio
async def test_create_database_sends_the_frame_and_returns_what_the_server_answers(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        s = await scene(world, [created()])
        try:
            info = await s.client.create_database("app", rf=2)
            assert info == RingDatabaseInfo(id=7, rf=2, storage="disk")
            (body,) = s.admin_bodies()
            assert read_canonical("adminCreateDatabaseDoc", body, "request")["name"] == "app"
        finally:
            await closing()


@aio
async def test_an_existing_database_is_a_conflict_or_none_when_the_caller_said_if_not_exists(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        try:
            first = await scene(world, [refusing("CONFLICT", 'database "app" exists')])
            with pytest.raises(errors.HoardDBError) as raised:
                await first.client.create_database("app")
            refusal = refusal_of(raised.value)
            assert refusal is not None and refusal.code == "CONFLICT"
            second = await scene(world, [refusing("CONFLICT", 'database "app" exists')])
            assert await second.client.create_database("app", if_not_exists=True) is None
            third = await scene(world, [refusing("PERMISSION_DENIED", "no role")])
            with pytest.raises(errors.HoardDBError) as denied:
                await third.client.create_database("app", if_not_exists=True)
            refusal = refusal_of(denied.value)
            assert refusal is not None, "only an existing database is let through"
            assert refusal.code == "PERMISSION_DENIED"
        finally:
            await closing()


@aio
async def test_create_bucket_sends_the_frame_returns_the_declaration_and_keeps_it(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        s = await scene(
            world,
            [bucket_created()],
            [
                lambda received, on: on.reply(
                    RING_REPLY,
                    received.request_id,
                    write_canonical("RingReplyDoc", {"write_outcome": "applied"}),
                )
            ],
        )
        try:
            info = await s.client.create_bucket(
                "app",
                "User",
                [RingFieldDecl("Name", "string"), RingFieldDecl("Purchases", "fifoStore")],
            )
            assert [(item.id, item.name, item.type) for item in info.fields] == [
                (1, "_id_", "any"),
                (2, "Name", "string"),
                (3, "Purchases", "fifoStore"),
            ]
            (body,) = s.admin_bodies()
            sent = read_canonical("adminCreateBucketDoc", body, "request")
            assert sent["fields"] == [
                {"name": "Name", "type": "string"},
                {"name": "Purchases", "type": "fifoStore"},
            ]
            await s.client.bucket("app", "User").upsert("ada", {"Name": "Ada"})
            assert s.describes() == 0, "the create is the only admin frame: no describe followed"
            assert [seen.opcode for seen in s.frames] == [ADMIN, KEYED]
        finally:
            await closing()


@aio
async def test_a_bucket_that_exists_with_other_fields_is_the_bucket_exists_refusal(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        s = await scene(
            world, [refusing("BUCKET_EXISTS", 'bucket "User" exists with other fields')]
        )
        try:
            with pytest.raises(errors.HoardDBError) as raised:
                await s.client.create_bucket("app", "User", [RingFieldDecl("Name", "string")])
            refusal = refusal_of(raised.value)
            assert refusal is not None and refusal.code == "BUCKET_EXISTS"
        finally:
            await closing()


CREATE_WORDS = [
    ("ring admin: create_bucket that did not start", "not_applied"),
    ("ring admin: create_bucket unknown outcome", "unknown"),
    ("ring admin: create_bucket that partly ran", "unknown"),
]


@aio
async def test_a_create_carries_the_write_outcome_of_the_error_frame(
    identity: faketls.Identity,
) -> None:
    """Each row, refused until the call's deadline: not_applied on every send comes back as the
    refusal itself, and an unknown word as an unknown outcome."""
    async with harness(identity) as world:
        try:
            for name, word in CREATE_WORDS:
                s = await scene(world, [error_row(name)] * 200)
                with pytest.raises(errors.HoardDBError) as raised:
                    await s.client.create_bucket(
                        "app",
                        "User",
                        [RingFieldDecl("Name", "string")],
                        call=CallOptions(timeout=0.05),
                    )
                assert raised.value.write_outcome == word, name
        finally:
            await closing()


async def create_either(
    client: RingClient, *, bucket: bool, call: CallOptions | None = None
) -> None:
    if bucket:
        await client.create_bucket("app", "User", [RingFieldDecl("Name", "string")], call=call)
    else:
        await client.create_database("app", call=call)


@aio
async def test_a_create_that_says_applied_or_nothing_is_declared_unknown(
    identity: faketls.Identity,
) -> None:
    """A create is several writes, so an applied step is not the create; and an older node's
    frame states nothing. Go's foldAdminTrail declares both unknown rather than applied or
    absent."""
    async with harness(identity) as world:
        try:
            for answer in (
                error_row("ring error: UNAVAILABLE of a write, applied"),
                refusing("UNAVAILABLE", "try again"),
            ):
                for bucket in (True, False):
                    s = await scene(world, [answer] * 200)
                    with pytest.raises(errors.HoardDBError) as raised:
                        await create_either(s.client, bucket=bucket, call=CallOptions(timeout=0.05))
                    assert raised.value.write_outcome == "unknown"
                    assert raised.value.wire_code == 6
        finally:
            await closing()


@aio
async def test_a_create_refused_before_its_first_step_is_sent_again_under_its_one_request_id(
    identity: faketls.Identity,
) -> None:
    """D8 (G5): a create answered not_applied wrote nothing on that attempt, so it is sent again
    under its one request id until an answer follows. Both creates repeat; drop_bucket and
    alter_database are not affected here (the client sends them once)."""
    async with harness(identity) as world:
        try:
            for bucket in (True, False):
                answers = [
                    error_row("ring admin: create_bucket that did not start"),
                    bucket_created() if bucket else created(),
                ]
                s = await scene(world, answers)
                await create_either(s.client, bucket=bucket)
                assert len(s.frames) == 2, "the refusal was sent again once"
                assert s.frames[0].request_id == s.frames[1].request_id, (
                    "a create repeats under its one request id"
                )
        finally:
            await closing()


@aio
async def test_a_create_keeps_the_least_certain_word_of_every_send(
    identity: faketls.Identity,
) -> None:
    """The fold is over the trail of words, not the last frame: not_applied and then unknown is
    unknown, and unknown and then not_applied is unknown too (Go's foldAdminTrail, G5)."""
    async with harness(identity) as world:
        try:
            for answers in (
                [
                    error_row("ring admin: create_bucket that did not start"),
                    error_row("ring admin: create_bucket unknown outcome"),
                ],
                [
                    error_row("ring admin: create_bucket unknown outcome"),
                    error_row("ring admin: create_bucket that did not start"),
                ],
            ):
                s = await scene(world, answers + [answers[0]] * 200)
                with pytest.raises(UnknownOutcomeError):
                    await create_either(s.client, bucket=True, call=CallOptions(timeout=0.05))
        finally:
            await closing()


@aio
async def test_a_create_refused_with_not_applied_to_the_deadline_ends_as_the_refusal(
    identity: faketls.Identity,
) -> None:
    """Every send said nothing was written, so the caller gets the refusal itself, not an unknown
    outcome, and every send carried the one request id."""
    async with harness(identity) as world:
        try:
            s = await scene(
                world, [error_row("ring admin: create_bucket that did not start")] * 200
            )
            with pytest.raises(errors.HoardDBError) as raised:
                await s.client.create_bucket(
                    "app", "User", [RingFieldDecl("Name", "string")], call=CallOptions(timeout=0.05)
                )
            assert raised.value.write_outcome == "not_applied", "the refusal as it came"
            assert len(s.frames) > 1, "the create kept being sent until the deadline"
            assert {seen.request_id for seen in s.frames} == {s.frames[0].request_id}
        finally:
            await closing()


@aio
async def test_stopping_is_sent_again_and_folds_like_unavailable(
    identity: faketls.Identity,
) -> None:
    """STOPPING is refused before the request is ordered, so a create repeats after it; when an
    earlier send said unknown, STOPPING ends as an unknown outcome, and alone it ends as itself."""
    async with harness(identity) as world:
        try:
            stopping = refusing("STOPPING", "the node is stopping")
            s = await scene(world, [stopping, stopping, bucket_created()])
            await create_either(s.client, bucket=True)
            assert len(s.frames) == 3, "STOPPING twice, then the answer"
            assert {seen.request_id for seen in s.frames} == {s.frames[0].request_id}

            after_unknown = await scene(
                world,
                [
                    error_row("ring admin: create_bucket unknown outcome"),
                    *([stopping] * 200),
                ],
            )
            with pytest.raises(UnknownOutcomeError):
                await create_either(
                    after_unknown.client, bucket=True, call=CallOptions(timeout=0.05)
                )

            alone = await scene(world, [stopping] * 200)
            with pytest.raises(errors.HoardDBError) as raised:
                await alone.client.create_bucket(
                    "app", "User", [RingFieldDecl("Name", "string")], call=CallOptions(timeout=0.05)
                )
            assert raised.value.code == "STOPPING", "every send wrote nothing: the refusal itself"
            assert not isinstance(raised.value, UnknownOutcomeError)
        finally:
            await closing()


@aio
async def test_a_create_of_unknown_outcome_says_to_read_the_state_back(
    identity: faketls.Identity,
) -> None:
    """Go's unknownAdminError advice, word for word: an admin command takes no request id to
    retry under, so the caller reads the cluster's state back."""
    async with harness(identity) as world:
        try:
            # Two sends that say the outcome is unknown, then the connection ends: the create
            # ends on a failure that is not a refusal, which the trail declares unknown. Ending it
            # by the call's deadline instead would fold the server's own word, which says the
            # command is safe to repeat.
            def ended(received: frame.Frame, on: FakeConnection) -> None:
                on.destroy()

            s = await scene(
                world, [error_row("ring admin: create_bucket unknown outcome")] * 2 + [ended]
            )
            with pytest.raises(UnknownOutcomeError) as raised:
                await create_either(s.client, bucket=True)
            assert raised.value.message.endswith(
                "Read the cluster's state back before running it again"
            ), raised.value.message
            assert "safe to repeat" not in raised.value.message
        finally:
            await closing()


# ---- dial ------------------------------------------------------------------------------------


async def real_node(world: Harness) -> tuple[Any, FakeScramNode]:
    node = FakeScramNode("admin", PASSWORD, salt_of(3), derive=derive_salted_password)
    answer = write_canonical(
        "adminDatabaseReplyDoc",
        {"cmd": "create_database", "database_id": 1, "rf": 1, "storage": "disk"},
    )
    ring = await world.ring(
        node=node,
        on_ring=lambda received, on: on.reply(RING_REPLY, received.request_id, answer),
    )
    return ring, node


@aio
async def test_dial_pins_the_fingerprint_logs_in_with_the_real_derivation_and_is_usable(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring, node = await real_node(world)
        client = await RingClient.dial(
            address=f"127.0.0.1:{ring.server.port}",
            password=PASSWORD,
            fingerprint=identity.fingerprint,
            use_known_servers=False,
        )
        try:
            info = await client.create_database("app")
            assert info is not None and info.rf == 1
            assert node.opened == 1
        finally:
            await client.aclose()


@aio
async def test_dial_refuses_a_wrong_fingerprint_a_missing_password_and_a_bad_address(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world:
        ring, node = await real_node(world)
        address = f"127.0.0.1:{ring.server.port}"
        with pytest.raises(errors.TlsTrustError):
            await RingClient.dial(
                address=address,
                password=PASSWORD,
                fingerprint="SHA256:" + "0" * 64,
                use_known_servers=False,
            )
        assert node.opened == 0, "nothing of the login was sent to a server whose key did not match"
        for password in ("", None):
            with pytest.raises(errors.ConfigError, match="password"):
                await RingClient.dial(
                    address=address,
                    password=password,
                    fingerprint=identity.fingerprint,
                    use_known_servers=False,
                )
        with pytest.raises(errors.ConfigError, match="host:port"):
            await RingClient.dial(address="localhost", password=PASSWORD, use_known_servers=False)
        with pytest.raises(errors.ConfigError, match="SHA256"):
            await RingClient.dial(
                address=address, password=PASSWORD, fingerprint="8c63", use_known_servers=False
            )
