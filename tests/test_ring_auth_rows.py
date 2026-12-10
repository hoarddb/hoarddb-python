# SPDX-License-Identifier: Apache-2.0
"""The ``auth`` and ``session`` rows of the corpus (clients/testdata/driver-vectors/v1.json),
replayed by the ring login and connection against a fake node. Three kinds of row, and what each
proves:

- a request a driver sends: the opening frame this login writes is the row's request, byte for
  byte (the row fixes the nonce, the client string and the protocol version), and the answer the row
  froze is decoded into the refusal it names;
- a request a driver never sends (a password in the login, channel binding, protocol 2, a proof with
  no challenge): this login's opening frame is not that frame and carries none of what the row
  refuses, and the server's refusal of it decodes into the row's reason and words;
- the two-frame exchanges the server varies per run (success, wrong password, unknown user, foreign
  nonce): the whole exchange runs against a node that holds the account, and the shapes of the
  answers are the row's.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

import faketls
import vectors
from aiokit import aio
from fakescram import FakeScramNode, salt_of, stand_in_derive
from hoarddb._bson import deserialize
from hoarddb._core import opcodes
from hoarddb.ring._login import (
    LoginEndedError,
    LoginFrame,
    LoginHoldingOffError,
    LoginInfo,
    LoginOptions,
    LoginRefusedError,
    RingLogin,
)
from ringserver import RING_REPLY, harness, start_ring_server, until

ROWS = [*vectors.driver_vectors(group="auth"), *vectors.driver_vectors(group="session")]
AUTH_ROWS = [row for row in ROWS if row["group"] == "auth"]
ROOT_PASSWORD = "vectors-root-password"
CLIENT = "hoarddb-vectors/1"


@pytest.fixture(scope="module")
def identity(tmp_path_factory: pytest.TempPathFactory) -> faketls.Identity:
    return faketls.make_identity(tmp_path_factory.mktemp("auth-id"), "auth")


def parts_of(message: str) -> tuple[str, str]:
    """The user name and the client nonce of a client-first message, whatever its gs2 header."""
    match = re.search(r"n=([^,]*),r=(.*)$", message)
    assert match is not None
    return match.group(1).replace("=2C", ",").replace("=3D", "="), match.group(2)


def frame_of(payload: dict[str, Any]) -> LoginFrame:
    return LoginFrame(opcode=payload["opcode"], payload=bytes.fromhex(payload["payload_hex"]))


def driver_sends(row: dict[str, Any]) -> bool:
    """Whether this driver's login can send the row's request at all."""
    body = row["request"]["payload_json"]
    return (
        row["request"]["opcode"] == opcodes.AUTH
        and str(body["message"]).startswith("n,,")
        and "password" not in body
        and body["protocol_version"]["$numberLong"] == "1"
    )


def test_the_corpus_holds_ten_login_rows_and_one_ping_row() -> None:
    assert len(AUTH_ROWS) == 10
    assert len(ROWS) == 11


@pytest.mark.parametrize("row", AUTH_ROWS, ids=lambda row: str(row["name"]))
@aio
async def test_the_login_replays_the_auth_row(row: dict[str, Any]) -> None:
    body = row["request"]["payload_json"]
    # A proof with no challenge is the one row whose request is not an AUTH: the login that answers
    # it is the ordinary one.
    if row["request"]["opcode"] == opcodes.AUTH:
        username, nonce = parts_of(str(body["message"]))
    else:
        username, nonce = "admin", "aG9hcmRkYi12ZWN0b3Itbm9uY2UtdjAw"
    proof: dict[str, Any] | None = row.get("proof")
    auth_fail: dict[str, Any] | None = row.get("auth_fail") or (proof or {}).get("auth_fail")
    node = FakeScramNode(username, ROOT_PASSWORD, salt_of(1))
    if proof is None:
        node.opening_reply = frame_of(row["response"])
    elif proof["response"]["opcode"] == opcodes.AUTH_FAIL:
        node.proof_reply = frame_of(proof["response"])
    derives = 0

    def count() -> None:
        nonlocal derives
        derives += 1

    login = RingLogin(
        LoginOptions(
            username=username,
            password=ROOT_PASSWORD,
            client_name=CLIENT,
            new_nonce=lambda: nonce,
            derive_salted=stand_in_derive,
            on_derive=count,
        )
    )
    info: LoginInfo | None = None
    failure: BaseException | None = None
    try:
        info = await login.exchange(node.connection(), "node:7433")
    except Exception as error:
        failure = error
    opening = node.requests[0]

    if driver_sends(row):
        assert node.payloads[0].hex() == row["request"]["payload_hex"], (
            "the opening frame is the row's request, byte for byte"
        )
    else:
        assert node.payloads[0].hex() != row["request"]["payload_hex"], (
            "this login never writes the row's request"
        )
        assert node.opcodes[0] == opcodes.AUTH, "the first frame of a login is AUTH, never a proof"
        if row["request"]["opcode"] == opcodes.AUTH:
            for member in opening:
                assert member in row["request"]["allowed_fields"], (
                    f"{member} is not one the row allows"
                )
        assert "password" not in opening
        assert "token" not in opening, "a login never carries a password or a token"
        assert opening["message"].startswith("n,,"), "no channel binding, no authorization identity"
        assert opening["protocol_version"] == 1

    if auth_fail is not None:
        assert isinstance(failure, LoginRefusedError), f"{row['name']}: {failure!r}"
        assert failure.auth_fail_code == auth_fail["reason"]
        assert f"({auth_fail['name']})" in str(failure), f"{failure} names {auth_fail['name']}"
        sentences: list[str] = auth_fail["message_contains"]
        for words in sentences:
            assert words in str(failure), f'the server\'s words "{words}" are in: {failure}'
        said = deserialize(frame_of((proof or row)["response"]).payload)
        assert str(said["message"]) in str(failure), "the server's whole sentence is kept"
        # What each refusal does to the login that got it: the exchange and credential refusals end
        # it, a rate limit holds it off, and "already logged in" does neither.
        node.opening_reply = None
        node.proof_reply = None
        following: BaseException | None = None
        try:
            await login.exchange(node.connection(), "node:7433")
        except Exception as error:
            following = error
        reason: int = auth_fail["reason"]
        if reason in (1, 5, 9):
            assert isinstance(following, LoginEndedError), f"the next login: {following!r}"
        elif reason == 6:
            assert isinstance(following, LoginHoldingOffError), f"the next login: {following!r}"
        else:
            assert isinstance(following, LoginRefusedError) or following is None, (
                f"the login was not ended: {following!r}"
            )
    else:
        assert info is not None, f"the exchange logs in: {failure!r}"
        assert proof is not None
        answered = deserialize(bytes.fromhex(proof["response"]["payload_hex"]))
        assert info.password_min_length == int(answered["password_min_length"])
        assert list(answered) == [
            "success",
            "message",
            "protocol_version",
            "server_version",
            "capabilities",
            "password_min_length",
            "server_final",
        ]
        assert derives == 1

    if proof is not None:
        proof_body = node.requests[1]
        assert list(proof_body) == proof["request"]["allowed_fields"], (
            "the second frame carries the row's one member"
        )
        assert re.fullmatch(r"c=biws,r=[^,]+,p=[A-Za-z0-9+/]{43}=", proof_body["message"]), (
            "the client-final is channel binding biws, the combined nonce and a 32-byte proof"
        )
        assert f"r={nonce}" in proof_body["message"], "the proof names the nonce this login sent"


@aio
async def test_ping_before_authentication_echoes_the_rows_request_id_with_no_payload(
    identity: faketls.Identity,
) -> None:
    import asyncio

    row = next(r for r in ROWS if r["group"] == "session")
    assert row["request"]["opcode"] == 160
    assert row["response"]["opcode"] == 161
    assert row["request"]["payload_hex"] == ""
    async with harness(identity) as world:
        ring = await start_ring_server(identity, world.servers)
        connection = await world.dial(ring)
        rid = bytes.fromhex(row["request"]["request_id_hex"])
        answer = asyncio.ensure_future(
            connection.request(row["request"]["opcode"], b"", request_id=rid)
        )
        await until(lambda: len(ring.seen) > 0, "the PING to arrive")
        received, on = ring.seen[0]
        assert received.opcode == 160
        assert received.request_id.hex() == row["request"]["request_id_hex"]
        on.reply(row["response"]["opcode"], received.request_id, b"")
        reply = await answer
        assert reply.opcode == 161
        assert reply.request_id.hex() == row["response"]["request_id_hex"]
        assert reply.payload == b""
    assert RING_REPLY == 223
