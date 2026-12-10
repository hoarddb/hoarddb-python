# SPDX-License-Identifier: Apache-2.0
"""The ring client over a fake in-process server (a real TLS 1.3 handshake and the real login; a
real server is unit 14's): describe, the header cache, and the one keyed call path. Each test is a
rule of the Go driver's Bucket.keyed and callKeyed: the header is learned once and kept;
SCHEMA_NOT_CURRENT learns it again and sends the request again under the same id; the
write_outcome trail is held across the whole request id, a header refresh included; a refusal a
later send may follow is sent again until the caller's deadline; a lost write is declared unknown
and never sent a second time here. Node's ring-client tests, one for one; a caller's AbortSignal
there is the cancelled task here."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from typing import Any

import pytest

import faketls
import rawbson
from aiokit import aio
from hoarddb import errors
from hoarddb._core import frame, opcodes
from hoarddb.ring._bucket import UndeclaredFieldError
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._client import CallOptions, RingClient, RingClientOptions
from hoarddb.ring._constants import CODES, OPCODE, READ_CLASS, UPDATE_OPERATOR, WRITE_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._errors import RingError, SchemaNotCurrentError
from hoarddb.ring._keyed import (
    RingFieldEntry,
    RingKeyedRequest,
    RingRead,
    RingWrite,
    decode_ring_keyed,
)
from hoarddb.ring._outcome import declared_unknown_outcome
from hoarddb.ring._primitives import Prologue, encode_string_id
from ringserver import RING_REPLY, FakeConnection, Harness, harness

ADMIN = 221
KEYED = 220
TOPOLOGY = OPCODE["OpRingTopology"]


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("ring-client-id"), "ring")


def code_of(name: str) -> int:
    return int(next(entry["value"] for entry in CODES if entry["name"] == name))


# ---- the fake server --------------------------------------------------------------------------

Answer = Callable[[frame.Frame, FakeConnection], None]


def describe_payload(
    decl_version: int,
    *,
    bucket_id: str = "1f4a2c9b7de30015",
    fields: list[dict[str, Any]] | None = None,
) -> bytes:
    return write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": bucket_id,
            "state": "active",
            "decl_version": decl_version,
            "schema_version_seen": decl_version,
            "fields": fields or [{"id": 1, "name": "_id_", "type": "any"}, NAME_FIELD],
        },
    )


NAME_FIELD = {"id": 2, "name": "Name", "type": "string"}


def describes(
    decl_version: int,
    *,
    bucket_id: str = "1f4a2c9b7de30015",
    fields: list[dict[str, Any]] | None = None,
) -> Answer:
    payload = describe_payload(decl_version, bucket_id=bucket_id, fields=fields)
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def refusing(code: str, message: str, word: str | None = None) -> Answer:
    elements = [
        rawbson.element(0x10, "code", rawbson.int32(code_of(code))),
        rawbson.string_element("message", message),
    ]
    if word is not None:
        elements.append(rawbson.string_element("write_outcome", word))
    payload = rawbson.document(*elements)
    return lambda received, on: on.reply(opcodes.ERROR, received.request_id, payload)


def answering(**members: Any) -> Answer:
    payload = write_canonical("RingReplyDoc", members or {"found": True})
    return lambda received, on: on.reply(RING_REPLY, received.request_id, payload)


def hanging_up(received: frame.Frame, on: FakeConnection) -> None:
    on.destroy()


@dataclass
class Scene:
    client: RingClient
    admin: list[Answer]
    keyed_script: list[Answer]
    # Every ring frame the server saw, in order.
    frames: list[frame.Frame] = field(default_factory=list[frame.Frame])

    def keyed_frames(self) -> list[RingKeyedRequest]:
        return [decode_ring_keyed(seen.payload) for seen in self.frames if seen.opcode == KEYED]

    def keyed_ids(self) -> list[str]:
        return [seen.request_id.hex() for seen in self.frames if seen.opcode == KEYED]

    def opcodes(self) -> list[int]:
        return [seen.opcode for seen in self.frames]


@contextlib.asynccontextmanager
async def scene(
    world: Harness,
    *,
    admin: list[Answer] | None = None,
    keyed: list[Answer] | None = None,
    **options: Any,
) -> AsyncGenerator[Scene]:
    admin_script = list(admin or [])
    keyed_script = list(keyed or [])
    seen: list[frame.Frame] = []

    def on_ring(received: frame.Frame, on: FakeConnection) -> None:
        # A node that cannot say who owns what: the client has no view and every call goes to
        # this node.
        if received.opcode == TOPOLOGY:
            refusing("INVALID_ARGUMENT", "this scene serves no topology")(received, on)
            return
        seen.append(received)
        script = admin_script if received.opcode == ADMIN else keyed_script
        if not script:
            raise AssertionError(
                f"the server was sent an unscripted frame (opcode {received.opcode}, "
                f"number {len(seen)})"
            )
        script.pop(0)(received, on)

    ring = await world.ring(on_ring=on_ring)
    settings: dict[str, Any] = {"backoff_random": lambda: 0.01}
    settings.update(options)
    client = await RingClient.connect(RingClientOptions(connection=world.options(ring), **settings))
    try:
        yield Scene(client, admin_script, keyed_script, seen)
    finally:
        client.close()


PROLOGUE = Prologue(epoch=0, state_seq=0, deadline_ms=0)


def int32_value(number: int) -> bytes:
    return b"\x10" + number.to_bytes(4, "little", signed=True)


def get_request(info: RingBucketInfo) -> RingKeyedRequest:
    """A get: a read, repeated until the deadline."""
    return RingKeyedRequest(
        PROLOGUE,
        read=RingRead(
            info.id,
            info.decl_version,
            info.schema_version_seen,
            encode_string_id("ada"),
            klass=READ_CLASS["RingClassGet"],
        ),
    )


def delete_request(info: RingBucketInfo) -> RingKeyedRequest:
    """A delete: a write that applies to the same effect, so it is repeated until the deadline."""
    return RingKeyedRequest(
        PROLOGUE,
        write=RingWrite(
            info.id,
            info.decl_version,
            info.schema_version_seen,
            encode_string_id("ada"),
            klass=WRITE_CLASS["OpDelete"],
        ),
    )


def inc_request(info: RingBucketInfo) -> RingKeyedRequest:
    """An increment: a write that would apply again, so it is sent again only where nothing was
    written."""
    return RingKeyedRequest(
        PROLOGUE,
        write=RingWrite(
            info.id,
            info.decl_version,
            info.schema_version_seen,
            encode_string_id("ada"),
            klass=WRITE_CLASS["OpUpdate"],
            fields=[
                RingFieldEntry(
                    field_id=2, update_op=UPDATE_OPERATOR["UpdateInc"], value=int32_value(1)
                )
            ],
        ),
    )


async def failure_of(awaitable: Any) -> BaseException:
    try:
        await awaitable
    except BaseException as error:
        return error
    raise AssertionError("the call did not fail")


# ---- describe and the header cache ------------------------------------------------------------


@aio
async def test_describe_sends_describe_bucket_returns_the_header_and_keeps_it(
    identity: faketls.Identity,
) -> None:
    async with harness(identity) as world, scene(world, admin=[describes(3)]) as seen:
        described = await seen.client.describe_bucket("app", "User")
        assert described.id == 0x1F4A2C9B7DE30015
        assert described.decl_version == 3
        assert [field.name for field in described.fields] == ["_id_", "Name"]
        assert len(seen.frames) == 1
        assert seen.frames[0].opcode == ADMIN
        again = await seen.client.bucket("app", "User").info()
        assert again.decl_version == 3
        assert len(seen.frames) == 1, "the cached header was used"


@aio
async def test_a_describe_the_server_refuses_is_the_servers_refusal_and_nothing_is_cached(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[refusing("PERMISSION_DENIED", "no role on app"), describes(1)]) as seen,
    ):
        error = await failure_of(seen.client.describe_bucket("app", "User"))
        assert isinstance(error, RingError) and error.code == "PERMISSION_DENIED"
        await seen.client.bucket("app", "User").info()
        assert len(seen.frames) == 2, "the refused describe left nothing in the cache"


@aio
async def test_a_describe_is_sent_under_a_fresh_request_id_each_time(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1), describes(1)]) as seen,
    ):
        await seen.client.describe_bucket("app", "User")
        await seen.client.describe_bucket("app", "User")
        assert seen.frames[0].request_id != seen.frames[1].request_id
        for request_id in (seen.client.next_request_id(), seen.client.next_request_id()):
            assert len(request_id) == 16
            assert any(request_id)


# ---- keyed: the header and the same-id resend --------------------------------------------------


@aio
async def test_a_keyed_call_describes_the_bucket_first_and_the_next_call_describes_nothing(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(3)], keyed=[answering(), answering()]) as seen,
    ):
        bucket = seen.client.bucket("app", "User")
        reply = await bucket.keyed(None, get_request)
        assert reply.found is True
        await bucket.keyed(None, get_request)
        assert seen.opcodes() == [ADMIN, KEYED, KEYED]
        for request in seen.keyed_frames():
            assert request.read is not None
            assert request.read.bucket_id == 0x1F4A2C9B7DE30015
            assert request.read.decl_version == 3
            assert request.read.schema_seen == 3


@aio
async def test_schema_not_current_refreshes_the_header_and_resends_under_the_same_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(2)],
            keyed=[refusing("SCHEMA_NOT_CURRENT", "the schema moved"), answering()],
        ) as seen,
    ):
        reply = await seen.client.bucket("app", "User").keyed(None, delete_request)
        assert reply.found is True
        assert seen.opcodes() == [ADMIN, KEYED, ADMIN, KEYED]
        first_id, second_id = seen.keyed_ids()
        assert first_id == second_id, "the refusal wrote nothing, so the id is sent again"
        first, second = seen.keyed_frames()
        assert first.write is not None and second.write is not None
        assert first.write.decl_version == 1
        assert second.write.decl_version == 2, "the resend carries the header just learned"


@aio
async def test_a_second_schema_not_current_is_the_callers_the_header_is_refreshed_once(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(2)],
            keyed=[
                refusing("SCHEMA_NOT_CURRENT", "moved"),
                refusing("SCHEMA_NOT_CURRENT", "again"),
            ],
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, get_request))
        assert isinstance(error, SchemaNotCurrentError)
        assert seen.opcodes() == [ADMIN, KEYED, ADMIN, KEYED]


UNKNOWN_BUCKET = "no bucket has the id 1f4a2c9b7de30015 in database app. Describe the bucket again"


@aio
async def test_an_unknown_bucket_id_after_a_drop_and_create_describes_and_resends(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1, bucket_id="1f4a2c9b7de30015"), describes(1, bucket_id="2" * 16)],
            keyed=[refusing("NOT_FOUND", UNKNOWN_BUCKET), answering()],
        ) as seen,
    ):
        await seen.client.bucket("app", "User").keyed(None, get_request)
        assert seen.opcodes() == [ADMIN, KEYED, ADMIN, KEYED]
        resent = seen.keyed_frames()[1].read
        assert resent is not None and resent.bucket_id == 0x2222222222222222


@aio
async def test_an_unknown_bucket_id_with_an_unchanged_header_is_true_and_returned(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(1)],
            keyed=[refusing("PERMISSION_DENIED", UNKNOWN_BUCKET)],
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, get_request))
        assert isinstance(error, RingError) and error.code == "PERMISSION_DENIED"
        assert seen.opcodes() == [ADMIN, KEYED, ADMIN], "no second keyed frame"


@aio
async def test_with_no_resend_a_stale_header_is_returned_as_it_came_and_forgotten(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(2)],
            keyed=[refusing("SCHEMA_NOT_CURRENT", "moved"), answering()],
            no_resend=True,
        ) as seen,
    ):
        bucket = seen.client.bucket("app", "User")
        error = await failure_of(bucket.keyed(None, get_request))
        assert isinstance(error, SchemaNotCurrentError)
        assert seen.opcodes() == [ADMIN, KEYED]
        await bucket.keyed(None, get_request)
        assert seen.opcodes() == [ADMIN, KEYED, ADMIN, KEYED], "the next call described again"


@aio
async def test_a_request_naming_a_field_the_cached_header_lacks_learns_the_header_once(
    identity: faketls.Identity,
) -> None:
    email = {"id": 3, "name": "Email", "type": "string"}
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[
                describes(1),
                describes(2, fields=[{"id": 1, "name": "_id_", "type": "any"}, NAME_FIELD, email]),
            ],
            keyed=[answering()],
        ) as seen,
    ):

        def wants_email(info: RingBucketInfo) -> RingKeyedRequest:
            if not any(declared.name == "Email" for declared in info.fields):
                raise UndeclaredFieldError('bucket app.User declares no field "Email"')
            return get_request(info)

        reply = await seen.client.bucket("app", "User").keyed(None, wants_email)
        assert reply.found is True
        assert seen.opcodes() == [ADMIN, ADMIN, KEYED]

    def wants_ghost(info: RingBucketInfo) -> RingKeyedRequest:
        raise UndeclaredFieldError('bucket app.User declares no field "Ghost"')

    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1), describes(1)]) as second,
    ):
        error = await failure_of(second.client.bucket("app", "User").keyed(None, wants_ghost))
        assert isinstance(error, RingError) and error.code == "FIELD_TYPE"
        assert "Ghost" in str(error)
        assert second.opcodes() == [ADMIN, ADMIN], "learned again once, and not a third time"


# ---- the write_outcome trail -------------------------------------------------------------------


@aio
async def test_the_trail_is_held_across_a_schema_refresh_unknown_is_never_reported_untouched(
    identity: faketls.Identity,
) -> None:
    # attempt 1: unknown; the delete repeats, so it is sent again. attempt 2: the schema moved.
    # attempt 3: a refusal that says nothing of the write.
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(2)],
            keyed=[
                refusing("UNAVAILABLE", "not synced", "unknown"),
                refusing("SCHEMA_NOT_CURRENT", "moved"),
                refusing("PERMISSION_DENIED", "no role"),
            ],
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, delete_request))
        assert declared_unknown_outcome(error), f"declared unknown, got {error!r}"
        assert len(set(seen.keyed_ids())) == 1, "all three attempts went under one id"
        assert len(seen.keyed_ids()) == 3


@aio
async def test_the_trail_keeps_the_word_applied_across_a_refresh(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1), describes(2)],
            keyed=[
                refusing("UNAVAILABLE", "not synced", "applied"),
                refusing("SCHEMA_NOT_CURRENT", "moved"),
                refusing("PERMISSION_DENIED", "no role"),
            ],
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, delete_request))
        assert isinstance(error, RingError) and error.code == "PERMISSION_DENIED", repr(error)
        assert error.write_outcome == "applied"


@aio
async def test_an_increment_answered_unavailable_with_unknown_is_declared_unknown(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world, admin=[describes(1)], keyed=[refusing("UNAVAILABLE", "not synced", "unknown")]
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, inc_request))
        assert declared_unknown_outcome(error)
        assert f"request id {seen.keyed_ids()[0]}" in str(error)
        assert len(seen.keyed_ids()) == 1, "not sent again"


# ---- the refusals a later send may follow -------------------------------------------------------


@aio
async def test_a_read_answered_unavailable_is_sent_again_under_the_same_id(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1)],
            keyed=[
                refusing("UNAVAILABLE", "not ready"),
                refusing("UNAVAILABLE", "not ready"),
                answering(),
            ],
        ) as seen,
    ):
        reply = await seen.client.bucket("app", "User").keyed(None, get_request)
        assert reply.found is True
        assert len(set(seen.keyed_ids())) == 1
        assert len(seen.keyed_ids()) == 3


@aio
async def test_a_write_answered_unavailable_with_not_applied_is_sent_again_any_write(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1)],
            keyed=[
                refusing("UNAVAILABLE", "not synced", "not_applied"),
                answering(write_outcome="applied", copies_confirmed=1),
            ],
        ) as seen,
    ):
        reply = await seen.client.bucket("app", "User").keyed(None, inc_request)
        assert reply.write_outcome == "applied"
        assert len(set(seen.keyed_ids())) == 1
        assert len(seen.keyed_ids()) == 2


@aio
async def test_stopping_is_sent_again_for_any_write(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1)],
            keyed=[
                refusing("STOPPING", "stopping"),
                answering(write_outcome="applied", copies_confirmed=1),
            ],
        ) as seen,
    ):
        await seen.client.bucket("app", "User").keyed(None, inc_request)
        assert len(seen.keyed_ids()) == 2


@aio
async def test_a_refusal_no_later_send_can_change_is_returned_at_once(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world, admin=[describes(1)], keyed=[refusing("PERMISSION_DENIED", "no role")]
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, get_request))
        assert isinstance(error, RingError) and error.code == "PERMISSION_DENIED"
        assert len(seen.keyed_ids()) == 1


@aio
async def test_with_no_resend_nothing_is_sent_again_a_passing_refusal_included(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(
            world,
            admin=[describes(1)],
            keyed=[refusing("UNAVAILABLE", "not ready")],
            no_resend=True,
        ) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, get_request))
        assert isinstance(error, RingError) and error.code == "UNAVAILABLE"
        assert len(seen.keyed_ids()) == 1


@aio
async def test_the_callers_deadline_ends_the_waiting_and_the_last_refusal_is_returned(
    identity: faketls.Identity,
) -> None:
    refusals = [refusing("UNAVAILABLE", "not ready") for _ in range(50)]
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=refusals) as seen,
    ):
        error = await failure_of(
            seen.client.bucket("app", "User").keyed(CallOptions(timeout=0.4), get_request)
        )
        assert isinstance(error, RingError) and error.code == "UNAVAILABLE", repr(error)


@aio
async def test_close_ends_a_call_waiting_to_send_again_with_client_closed_and_no_timer(
    identity: faketls.Identity,
) -> None:
    refusals = [refusing("UNAVAILABLE", "not ready") for _ in range(50)]
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=refusals, backoff_random=lambda: 0.99) as seen,
    ):
        pending = asyncio.ensure_future(
            failure_of(
                seen.client.bucket("app", "User").keyed(CallOptions(timeout=20), get_request)
            )
        )
        await asyncio.sleep(0.15)
        seen.client.close()
        error = await pending
        assert isinstance(error, errors.ClientClosedError), repr(error)


# ---- a lost connection --------------------------------------------------------------------------


@aio
async def test_a_write_whose_connection_ended_after_it_was_sent_is_declared_unknown(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=[hanging_up]) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, delete_request))
        assert declared_unknown_outcome(error), repr(error)
        assert seen.keyed_ids()[0] in str(error), "the message names the request id"


@aio
async def test_a_read_whose_connection_ended_is_the_connection_error_not_an_unknown_outcome(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=[hanging_up]) as seen,
    ):
        error = await failure_of(seen.client.bucket("app", "User").keyed(None, get_request))
        assert isinstance(error, errors.ConnectionFailedError), repr(error)
        assert declared_unknown_outcome(error) is False


@aio
async def test_a_callers_own_request_id_is_the_one_on_the_wire(identity: faketls.Identity) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=[answering()]) as seen,
    ):
        request_id = seen.client.next_request_id()
        await seen.client.bucket("app", "User").keyed(
            CallOptions(request_id=request_id), delete_request
        )
        assert seen.keyed_ids() == [request_id.hex()]


@aio
async def test_a_cancelled_call_ends_only_itself_and_the_client_goes_on(
    identity: faketls.Identity,
) -> None:
    async with (
        harness(identity) as world,
        scene(world, admin=[describes(1)], keyed=[lambda received, on: None, answering()]) as seen,
    ):
        bucket = seen.client.bucket("app", "User")
        task = asyncio.ensure_future(bucket.keyed(None, get_request))
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        reply = await bucket.keyed(None, get_request)
        assert reply.found is True
