# SPDX-License-Identifier: Apache-2.0
"""The server half of the login exchange, with no socket: a node that holds one account, challenges
with the account's salt and checks the proof, as the server does (SCRAM over a derived key). The
derivation is a fast stand-in on both halves, so a test runs the whole exchange in milliseconds; the
real Argon2id is proven against the vectors in test_ring_argon2.py. Each field a test overrides is
one thing the real server could do wrong or differently."""

from __future__ import annotations

import base64
import hashlib
import hmac
import itertools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from hoarddb._bson import deserialize, serialize
from hoarddb.ring._login import LoginFrame, LoginTransport
from hoarddb.ring._scram import (
    ScramParams,
    auth_message,
    keys_from_salted_password,
    server_signature,
)

AUTH = 0x01
AUTH_OK = 0x02
AUTH_FAIL = 0x03
AUTH_CHALLENGE = 0x05
AUTH_PROOF = 0x06
ERROR = 0xA2
PASSWORD = "correct horse battery staple"


async def stand_in_derive(password: bytes, salt: bytes, params: ScramParams) -> bytes:
    """What both halves derive with in a test: one PBKDF2 round, not Argon2id."""
    return hashlib.pbkdf2_hmac("sha256", password, salt, 1, 32)


def salt_of(fill: int) -> bytes:
    return bytes([fill]) * 16


def frame_of(opcode: int, document: dict[str, Any]) -> LoginFrame:
    return LoginFrame(opcode=opcode, payload=serialize(document))


def auth_fail_frame(reason: int, message: str) -> LoginFrame:
    return frame_of(AUTH_FAIL, {"reason": reason, "message": message})


@dataclass
class _Pending:
    nonce: str
    client_first_bare: str
    server_first: str


_node_numbers = itertools.count(1)


class FakeScramNode:
    def __init__(
        self,
        username: str,
        password: str,
        salt: bytes,
        derive: Callable[[bytes, bytes, ScramParams], Awaitable[bytes]] = stand_in_derive,
    ) -> None:
        # What the node derives its stored keys with: the stand-in unless a test runs the real
        # Argon2id on both halves.
        self.derive = derive
        self.username = username
        self.password = password
        self.salt = salt
        # The address a login says it is talking to: one per node, so a test can tell two apart.
        self.address = f"node-{next(_node_numbers)}.test:7433"
        self.opened = 0  # connections that sent a first frame
        self.payloads: list[bytes] = []  # the raw payload of every request, in order
        self.proofs = 0  # AUTH_PROOF frames received
        self.client_firsts: list[str] = []
        self.requests: list[dict[str, Any]] = []  # the documents received, in order
        self.opcodes: list[int] = []
        self.opening_reply: LoginFrame | None = None  # replaces the answer to the opening AUTH
        self.proof_reply: LoginFrame | None = None  # replaces the answer to AUTH_PROOF
        # replaces the server-first message, given the client's nonce
        self.challenge_override: Callable[[str], str] | None = None
        # replaces the AUTH_OK document, given the real server-final
        self.auth_ok: Callable[[str], dict[str, Any]] | None = None

    def change_password(self, password: str, salt: bytes) -> None:
        self.password = password
        self.salt = salt

    def connection(self) -> LoginTransport:
        """One connection's worth of the server: the transport a login exchanges over."""
        return _FakeConnection(self)


class _FakeConnection:
    def __init__(self, node: FakeScramNode) -> None:
        self._node = node
        self._pending: _Pending | None = None

    async def exchange(self, opcode: int, payload: bytes) -> LoginFrame:
        node = self._node
        request = deserialize(payload)
        node.payloads.append(payload)
        node.requests.append(request)
        node.opcodes.append(opcode)
        if opcode == AUTH:
            node.opened += 1
            message: str = request["message"]
            node.client_firsts.append(message)
            if node.opening_reply is not None:
                return node.opening_reply
            bare = message[len("n,,") :]
            client_nonce = bare.split(",")[1][2:]
            nonce = client_nonce + "S" * 32
            salt_text = base64.b64encode(node.salt).decode("ascii")
            server_first = (
                node.challenge_override(client_nonce)
                if node.challenge_override is not None
                else f"r={nonce},s={salt_text},i=3,k=65536,l=4"
            )
            self._pending = _Pending(nonce, bare, server_first)
            return frame_of(AUTH_CHALLENGE, {"message": server_first})
        node.proofs += 1
        if node.proof_reply is not None:
            return node.proof_reply
        pending = self._pending
        if pending is None:
            return auth_fail_frame(9, "a proof with no challenge")
        salted = await node.derive(node.password.encode(), node.salt, ScramParams(3, 65536, 4))
        keys = keys_from_salted_password(salted)
        final: str = request["message"]
        proof = base64.b64decode(final[final.index(",p=") + 3 :])
        message_bytes = auth_message(pending.client_first_bare, pending.server_first, pending.nonce)
        # The client key is the proof XOR the signature of the AuthMessage under the stored key; its
        # hash is the stored key.
        signature = hmac.new(keys.stored_key, message_bytes, hashlib.sha256).digest()
        client_key = bytes(a ^ b for a, b in zip(proof, signature, strict=True))
        if not hmac.compare_digest(hashlib.sha256(client_key).digest(), keys.stored_key):
            return auth_fail_frame(1, "the password is wrong")
        server_final = (
            "v=" + base64.b64encode(server_signature(keys.server_key, message_bytes)).decode()
        )
        document: dict[str, Any] = (
            node.auth_ok(server_final)
            if node.auth_ok is not None
            else {
                "success": True,
                "message": "",
                "protocol_version": 1,
                "server_version": "fake-1.3",
                "capabilities": [],
                "password_min_length": 12,
                "server_final": server_final,
            }
        )
        return frame_of(AUTH_OK, document)


def document_of(frame: LoginFrame) -> dict[str, Any]:
    return deserialize(frame.payload)
