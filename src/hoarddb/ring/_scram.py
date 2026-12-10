# SPDX-License-Identifier: Apache-2.0
"""The arithmetic and the grammar of the login: SCRAM (RFC 5802) over a key derived with Argon2id,
the mechanism ``scram-argon2id``. Pure functions, no socket and no clock: the exchange that uses
them is ring/_login.py. The Go driver's internal/auth/scram.go is the reference, and
scram-argon2id.json holds the known answers both are tested against. Everything the server sends is
checked before anything is derived or sent back.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import re
import secrets
import unicodedata
from dataclasses import dataclass
from typing import Final

# The length of every key and signature: a SHA-256 output.
KEY_LENGTH: Final = 32
# The gs2 header of a client-first message: no channel binding, no authorization identity.
GS2_HEADER: Final = "n,,"

_CLIENT_NONCE_BYTES: Final = 24
_MIN_SERVER_NONCE_CHARS: Final = 24
_MAX_USERNAME_BYTES: Final = 1021
_CHANNEL_BINDING_NONE: Final = "c=biws"

# The work the driver derives at: the server's accepted window. A challenge outside it is refused
# before any derivation, so a hostile or broken server cannot make the client spend a gigabyte or
# run for minutes.
MIN_MEMORY_KIB: Final = 65536
MAX_MEMORY_KIB: Final = 131072
MIN_ITERATIONS: Final = 3
MAX_ITERATIONS: Final = 6
MIN_PARALLELISM: Final = 1
MAX_PARALLELISM: Final = 16
MIN_SALT_LENGTH: Final = 16
MAX_SALT_LENGTH: Final = 64

_UINT32_MAX: Final = 0xFFFFFFFF
_ATTRIBUTES: Final = ("r", "s", "i", "k", "l")
_CANONICAL_NUMBER: Final = re.compile(r"0|[1-9][0-9]*")
_BASE64_TEXT: Final = re.compile(r"[A-Za-z0-9+/]*={0,2}")
_PRINTABLE_ASCII: Final = re.compile(r"[\x21-\x7e]*")


class ScramError(ValueError):
    """The challenge or the server's proof broke a rule of the mechanism. The message says which."""


@dataclass(frozen=True, slots=True)
class ScramParams:
    """The work factor a challenge asks for."""

    iterations: int
    memory_kib: int
    parallelism: int


@dataclass(frozen=True, slots=True)
class ScramChallenge:
    """A challenge the driver accepted."""

    nonce: str
    salt: bytes
    params: ScramParams


@dataclass(frozen=True, slots=True)
class ScramKeys:
    """The three keys a salted password gives."""

    client_key: bytes
    stored_key: bytes
    server_key: bytes


def _hmac(key: bytes, message: bytes) -> bytes:
    return hmac.new(key, message, hashlib.sha256).digest()


def _window_violation(params: ScramParams, salt_length: int) -> str:
    if not MIN_MEMORY_KIB <= params.memory_kib <= MAX_MEMORY_KIB:
        return (
            f"its memory cost is {params.memory_kib} KiB and this driver derives at "
            f"{MIN_MEMORY_KIB} to {MAX_MEMORY_KIB} KiB"
        )
    if not MIN_ITERATIONS <= params.iterations <= MAX_ITERATIONS:
        return (
            f"it takes {params.iterations} iterations and this driver derives at "
            f"{MIN_ITERATIONS} to {MAX_ITERATIONS}"
        )
    if not MIN_PARALLELISM <= params.parallelism <= MAX_PARALLELISM:
        return (
            f"its parallelism is {params.parallelism} and this driver derives at "
            f"{MIN_PARALLELISM} to {MAX_PARALLELISM}"
        )
    if not MIN_SALT_LENGTH <= salt_length <= MAX_SALT_LENGTH:
        return (
            f"its salt is {salt_length} bytes and this driver derives at "
            f"{MIN_SALT_LENGTH} to {MAX_SALT_LENGTH}"
        )
    return ""


def check_username(username: str) -> str | None:
    """Why a user name cannot log in, or None when it can: the rules the server holds a name to."""
    if username == "":
        return "the user name is empty"
    try:
        encoded = username.encode("utf-8")
    except UnicodeEncodeError:
        # A lone surrogate is what a str holds in place of bytes that are not UTF-8.
        return "the user name is not valid UTF-8"
    if len(encoded) > _MAX_USERNAME_BYTES:
        return (
            f"the user name is {len(encoded)} bytes and a server accepts at most "
            f"{_MAX_USERNAME_BYTES}"
        )
    if any(unicodedata.category(char) == "Cc" for char in username):
        return "the user name holds a control character"
    return None


def escape_username(username: str) -> str:
    """The saslname of a user name (RFC 5802 section 5.1): ``=`` and ``,`` are written as ``=3D``
    and ``=2C``."""
    return username.replace("=", "=3D").replace(",", "=2C")


def new_client_nonce() -> str:
    """A fresh client nonce: 24 random bytes in standard base64."""
    return base64.b64encode(secrets.token_bytes(_CLIENT_NONCE_BYTES)).decode("ascii")


def client_first_bare(username: str, client_nonce: str) -> str:
    """The client-first-message-bare: ``n=<saslname>,r=<nonce>``."""
    return f"n={escape_username(username)},r={client_nonce}"


def _canonical_uint32(text: str) -> int | None:
    """The decimal text of a 32-bit unsigned number, written the shortest way, or None."""
    if not _CANONICAL_NUMBER.fullmatch(text):
        return None
    value = int(text)
    return value if value <= _UINT32_MAX else None


def _canonical_base64(text: str) -> bytes | None:
    """Standard base64 in its one canonical spelling (padded, no line breaks), as bytes; None for
    any other."""
    if not _BASE64_TEXT.fullmatch(text) or len(text) % 4 != 0:
        return None
    try:
        data = base64.b64decode(text, validate=True)
    except binascii.Error:
        return None
    return data if base64.b64encode(data).decode("ascii") == text else None


def parse_server_first(server_first: str, client_nonce: str) -> ScramChallenge:
    """Reads the server-first message: exactly ``r``, ``s``, ``i``, ``k``, ``l`` in that order, a
    nonce that extends the client's by at least 24 printable characters, a salt in canonical
    standard base64, numbers in their shortest decimal form, and a work factor inside the window.
    Anything else is refused with the reason, and nothing is derived or sent."""
    attributes = server_first.split(",")
    if len(attributes) != len(_ATTRIBUTES):
        raise ScramError(
            f"the challenge has {len(attributes)} attributes, not the five r, s, i, k, l"
        )
    values: list[str] = []
    for position, (attribute, name) in enumerate(zip(attributes, _ATTRIBUTES, strict=True), 1):
        head, equals, value = attribute.partition("=")
        if equals == "" or head != name:
            raise ScramError(f'attribute {position} of the challenge is not "{name}="')
        values.append(value)
    nonce, salt_text, *numbers = values
    if not nonce.startswith(client_nonce):
        raise ScramError("the challenge's nonce does not start with the nonce this client sent")
    added = len(nonce) - len(client_nonce)
    if added < _MIN_SERVER_NONCE_CHARS:
        raise ScramError(
            f"the server's part of the challenge's nonce is {added} characters, "
            f"under {_MIN_SERVER_NONCE_CHARS}"
        )
    if not _PRINTABLE_ASCII.fullmatch(nonce):
        raise ScramError("the challenge's nonce holds a character that is not printable ASCII")
    salt = _canonical_base64(salt_text)
    if salt is None:
        raise ScramError("the challenge's salt is not canonical standard base64")
    parsed: list[int] = []
    for name, text in zip(_ATTRIBUTES[2:], numbers, strict=True):
        number = _canonical_uint32(text)
        if number is None:
            raise ScramError(f'the challenge\'s "{name}" is not a decimal number')
        parsed.append(number)
    params = ScramParams(iterations=parsed[0], memory_kib=parsed[1], parallelism=parsed[2])
    violation = _window_violation(params, len(salt))
    if violation:
        raise ScramError(f"the challenge is outside the work this driver derives at: {violation}")
    return ScramChallenge(nonce=nonce, salt=salt, params=params)


def keys_from_salted_password(salted: bytes) -> ScramKeys:
    """The client key, the stored key and the server key of a salted password."""
    client_key = _hmac(salted, b"Client Key")
    return ScramKeys(
        client_key=client_key,
        stored_key=hashlib.sha256(client_key).digest(),
        server_key=_hmac(salted, b"Server Key"),
    )


def auth_message(client_first_bare_text: str, server_first: str, nonce: str) -> bytes:
    """The AuthMessage that both proofs sign: client-first-bare, server-first and
    client-final-without-proof."""
    text = f"{client_first_bare_text},{server_first},{_CHANNEL_BINDING_NONE},r={nonce}"
    return text.encode("utf-8")


def client_final(nonce: str, proof: bytes) -> str:
    """The client-final-message: the channel binding, the combined nonce and the proof."""
    return f"{_CHANNEL_BINDING_NONE},r={nonce},p={base64.b64encode(proof).decode('ascii')}"


def client_proof(keys: ScramKeys, message: bytes) -> bytes:
    """The ClientProof: the client key XOR the signature of the AuthMessage under the stored key."""
    signature = _hmac(keys.stored_key, message)
    return bytes(a ^ b for a, b in zip(keys.client_key, signature, strict=True))


def server_signature(server_key: bytes, message: bytes) -> bytes:
    """The ServerSignature: the AuthMessage signed under the server key."""
    return _hmac(server_key, message)


def parse_server_final(server_final: str) -> bytes:
    """Reads ``v=<base64 of 32 bytes>``; any other server-final is refused."""
    if not server_final.startswith("v="):
        raise ScramError('its server_final does not start with "v="')
    signature = _canonical_base64(server_final[2:])
    if signature is None or len(signature) != KEY_LENGTH:
        raise ScramError(f"its server_final is not the base64 of a {KEY_LENGTH}-byte signature")
    return signature


def server_signature_checks(server_key: bytes, message: bytes, signature: bytes) -> bool:
    """Whether the server's signature is the one this login's keys give (constant time)."""
    return hmac.compare_digest(server_signature(server_key, message), signature)
