# SPDX-License-Identifier: Apache-2.0
"""The login of a ring connection: the challenge-response exchange (mechanism ``scram-argon2id``)
that every socket runs before anything else, and the state that outlives a socket. The password is
sent to nobody: the client derives keys from it once and answers each connection's challenge with a
proof, and the server proves in return that it holds the account's credential. The Go driver's
internal/auth/login.go is the reference, and its rules are kept: keys are derived once per login, a
node that challenges with another salt is lagging for 5 seconds and after that the password has
changed, and a refusal that says the credential or the exchange is wrong ends the login for good so
a bad password is sent once, not on every redial.

Nothing here is public yet: the client that owns a login is a later unit.
"""

from __future__ import annotations

import asyncio
import struct
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Final, NoReturn, Protocol, cast

from hoarddb import errors
from hoarddb._bson import deserialize
from hoarddb._core import frame, opcodes
from hoarddb._version import __version__
from hoarddb.ring import _scram
from hoarddb.ring._argon2 import derive_salted_password
from hoarddb.ring._scram import ScramChallenge, ScramError, ScramKeys, ScramParams

# The AUTH_CHALLENGE and AUTH_PROOF opcodes of the exchange (the earlier table does not list them).
AUTH_CHALLENGE: Final = 0x05
AUTH_PROOF: Final = 0x06
MECHANISM: Final = "scram-argon2id"

# How long a node may challenge with a salt other than the one this login derived at before the
# password is taken to have changed.
LAG_GRACE_SECONDS: Final = 5.0
# How long logins are held off after the server said this address failed too often.
RATE_LIMITED_HOLD_SECONDS: Final = 5.0

# The reasons of an AUTH_FAIL, by number. 9 is the exchange breaking a rule; it has no name in the
# earlier table, so it reads as CREDENTIALS in ``reason`` while ``reason_code`` keeps the number.
_AUTH_FAIL_NAMES: Final = {
    1: "CREDENTIALS",
    5: "PROTOCOL_MISMATCH",
    6: "RATE_LIMITED",
    7: "ALREADY_AUTHED",
    8: "INTERNAL",
    9: "EXCHANGE",
}
_ENDING_REASONS: Final = (1, 5, 9)
_RATE_LIMITED: Final = 6


@dataclass(frozen=True, slots=True)
class LoginFrame:
    """One frame of the exchange: the opcode and the BSON payload."""

    opcode: int
    payload: bytes


class LoginTransport(Protocol):
    """What a login sends its frames over: one connection, which writes the request payload and
    returns the frame that answers it."""

    async def exchange(self, opcode: int, payload: bytes) -> LoginFrame: ...


@dataclass(frozen=True, slots=True)
class LoginInfo:
    """What the server said in AUTH_OK."""

    server_version: str
    protocol_version: int
    capabilities: list[str]
    # The shortest new password the server accepts.
    password_min_length: int


# Derives the salted password; Argon2id unless a test puts a faster function here.
DeriveSalted = Callable[[bytes, bytes, ScramParams], Awaitable[bytes]]


@dataclass(frozen=True, slots=True)
class LoginOptions:
    """What a login needs."""

    username: str
    password: str
    # What the server's log shows for this client; ``hoarddb-python/<version>`` when absent.
    client_name: str | None = None
    # The clock, in seconds; only the lag grace and the rate-limit hold read it.
    now: Callable[[], float] | None = None
    derive_salted: DeriveSalted | None = None
    new_nonce: Callable[[], str] | None = None
    # Called each time the password is run through the derivation, so a test can count them.
    on_derive: Callable[[], None] | None = None


class LoginRefusedError(errors.AuthenticationError):
    """The server refused the login: AUTH_FAIL with its reason code (1 credentials, 5 protocol
    mismatch, 6 rate limited, 7 already authenticated, 8 internal, 9 exchange)."""

    auth_fail_code: int

    def __init__(self, address: str, username: str, code: int, server_message: str) -> None:
        name = "NOT_SUCCESSFUL" if code == 0 else _AUTH_FAIL_NAMES.get(code, f"UNKNOWN({code})")
        super().__init__(
            f'{address} refused the login of user "{username}" ({name}): {server_message}. '
            f"{_fix_for(code, username)}",
            reason=_AUTH_FAIL_NAMES.get(code, "CREDENTIALS") if code != 9 else "CREDENTIALS",
            reason_code=code,
            operation="auth",
            target=address,
            retryable=code in (6, 8),
        )
        self.auth_fail_code = code


def _fix_for(code: int, username: str) -> str:
    if code == 1:
        return (
            f'Check the user name and the password in the client options (user "{username}"); '
            "the root password is HOARDDB_ROOT_PASSWORD on the server. The login is not sent "
            "again, because repeated failures lock this address out"
        )
    if code == 5:
        return (
            "The server speaks another protocol version than this driver. "
            "Upgrade the driver or the server"
        )
    if code == _RATE_LIMITED:
        return (
            "The server is refusing logins from this address for a while after too many "
            "failures. Wait a few seconds and connect again"
        )
    if code == 7:
        return (
            "A second login was sent on a connection that was logged in. This is a driver bug; "
            "please report it"
        )
    if code == 8:
        return (
            "The server could not check the login just now, which is not a credential failure. "
            "Try again shortly or use another node"
        )
    if code == 9:
        return (
            "The login exchange broke a rule the server holds it to. This is a driver bug; "
            "please report it"
        )
    return (
        "A server newer than this driver may have sent a reason it does not know. "
        "Upgrade the driver"
    )


class LoginEndedError(errors.AuthenticationError):
    """The login was refused earlier and is not sent again; the refusal is its cause."""

    auth_fail_code: int

    def __init__(self, refused: LoginRefusedError, username: str) -> None:
        super().__init__(
            f'the login of user "{username}" was refused earlier and is not sent again: '
            f"{refused.message}",
            reason=refused.reason,
            reason_code=refused.reason_code,
            operation="auth",
            target=refused.target,
        )
        self.auth_fail_code = refused.auth_fail_code
        self.__cause__ = refused


class LoginHoldingOffError(errors.AuthenticationError):
    """Logins are held off for a few seconds after a rate-limited refusal."""

    def __init__(self, seconds_left: float, refused: LoginRefusedError) -> None:
        super().__init__(
            f"holding off logins for another {seconds_left:.1f} s after: {refused.message}",
            reason="RATE_LIMITED",
            reason_code=_RATE_LIMITED,
            operation="auth",
            retryable=True,
        )
        self.__cause__ = refused


class PasswordChangedError(errors.AuthenticationError):
    """Every node now challenges with a salt other than the one this login derived at: the
    account's password changed."""

    def __init__(self, username: str) -> None:
        super().__init__(
            f'the password for user "{username}" changed; reconnect with the new password '
            "(create a new client with it)",
            reason="CREDENTIALS",
            operation="auth",
        )


class ServerProofError(errors.AuthenticationError):
    """The server could not prove it holds the account's credential: it is not the node it claims
    to be."""

    def __init__(self, address: str, username: str, detail: str) -> None:
        super().__init__(
            f'the server at {address} could not prove it holds the credential of user "{username}" '
            f"({detail}); it is not the hoarddb node it claims to be, or its user store is "
            "damaged. Nothing was sent after the login",
            reason="SERVER_PROOF",
            operation="auth",
            target=address,
        )


class LaggingNodeError(errors.AuthenticationError):
    """A node challenged with a salt other than the one this login derived at, inside the grace:
    it may not have applied the account's latest change yet."""

    def __init__(self, address: str, username: str) -> None:
        super().__init__(
            f'the server at {address} challenged the login of user "{username}" with a salt '
            "other than the one this client derived its keys at; the node may not have applied "
            "the account's latest change yet, so no proof was sent. Retry in a moment or use "
            "another node",
            reason="LAGGING_NODE",
            operation="auth",
            target=address,
            retryable=True,
        )


class ChallengeRefusedError(errors.ProtocolError):
    """The challenge broke the grammar or the window of the mechanism, so nothing was derived or
    sent."""

    def __init__(self, address: str, detail: str) -> None:
        super().__init__(
            f"the server at {address} sent a login challenge this driver refuses, so nothing was "
            f"derived or sent: {detail}",
            operation="auth",
            target=address,
        )


class UnexpectedAuthReplyError(errors.ProtocolError):
    """The server answered AUTH with something that is neither a challenge nor a refusal of the
    login."""

    def __init__(self, address: str, detail: str) -> None:
        super().__init__(
            f"the server at {address} answered AUTH with {detail}. The connection was discarded",
            operation="auth",
            target=address,
        )


@dataclass(slots=True)
class _Derived:
    salt: bytes
    params: ScramParams
    keys: ScramKeys


@dataclass(slots=True)
class _Sighting:
    salt: bytes
    params: ScramParams
    address: str
    at: float


def _same_challenge(held: _Derived | _Sighting, offered: ScramChallenge) -> bool:
    return held.salt == offered.salt and held.params == offered.params


def _cstring(name: str) -> bytes:
    return name.encode("utf-8") + b"\x00"


def _string(name: str, value: str) -> bytes:
    text = value.encode("utf-8") + b"\x00"
    return b"\x02" + _cstring(name) + struct.pack("<i", len(text)) + text


def _document(*elements: bytes) -> bytes:
    body = b"".join(elements) + b"\x00"
    return struct.pack("<i", len(body) + 4) + body


def _opening_payload(client_first: str, client: str) -> bytes:
    # protocol_version is an int64 and capabilities an empty array, as the corpus row writes them;
    # the codec of the earlier wire would write the 1 as an int32.
    return _document(
        _string("mechanism", MECHANISM),
        _string("message", client_first),
        b"\x12" + _cstring("protocol_version") + struct.pack("<q", frame.VERSION),
        b"\x04" + _cstring("capabilities") + _document(),
        _string("client", client),
    )


def _int_of(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _decoded(payload: bytes) -> dict[str, Any]:
    return deserialize(payload) if payload else {}


class RingLogin:
    """One account's login, shared by every connection of a client. Its password is held as bytes
    until the keys are derived and cleared then; its keys and its end are what a redial needs."""

    __slots__ = (
        "_client_name",
        "_derive_salted",
        "_deriving",
        "_ended",
        "_held",
        "_keys",
        "_new_nonce",
        "_now",
        "_on_derive",
        "_password",
        "_sighting",
        "_username_problem",
        "username",
    )

    def __init__(self, options: LoginOptions) -> None:
        self.username = options.username
        self._username_problem = _scram.check_username(options.username)
        self._client_name = options.client_name or f"hoarddb-python/{__version__}"
        self._now: Callable[[], float] = options.now or time.monotonic
        self._derive_salted: DeriveSalted = options.derive_salted or derive_salted_password
        self._new_nonce: Callable[[], str] = options.new_nonce or _scram.new_client_nonce
        self._on_derive = options.on_derive
        self._password: bytearray | None = (
            bytearray(options.password.encode("utf-8")) if options.password else None
        )
        self._keys: _Derived | None = None
        self._deriving: asyncio.Future[_Derived] | None = None
        self._sighting: _Sighting | None = None
        self._ended: errors.HoardDBError | None = None
        self._held: tuple[LoginRefusedError, float] | None = None

    def ready(self) -> None:
        """Raises when a login cannot be tried: no password, a user name the server refuses, a login
        that ended, or one held off."""
        if self._username_problem is not None:
            raise errors.ConfigError(
                f"the user {self.username!r} cannot log in: {self._username_problem}. "
                "Use the user name the server was given",
                code="INVALID_OPTIONS",
                operation="connect",
            )
        if self._password is None and self._keys is None and self._ended is None:
            raise errors.ConfigError(
                f'No password for user "{self.username}": pass password= in the options. The '
                "password is never sent; the driver derives a key from it and proves it holds it",
                code="INVALID_OPTIONS",
                operation="connect",
            )
        if self._ended is not None:
            raise self._ended
        if self._held is not None and self._now() < self._held[1]:
            raise LoginHoldingOffError(self._held[1] - self._now(), self._held[0])

    async def exchange(self, transport: LoginTransport, address: str) -> LoginInfo:
        """Runs the exchange on one connection and returns what the server said."""
        self.ready()
        client_nonce = self._new_nonce()
        bare = _scram.client_first_bare(self.username, client_nonce)
        challenge_frame = await transport.exchange(
            opcodes.AUTH, _opening_payload(_scram.GS2_HEADER + bare, self._client_name)
        )
        if challenge_frame.opcode != AUTH_CHALLENGE:
            raise self._refused(challenge_frame, address)
        try:
            document = _decoded(challenge_frame.payload)
            server_first = document.get("message")
            if not isinstance(server_first, str):
                raise ChallengeRefusedError(address, "its payload has no message")
        except errors.ProtocolError as bad:
            if isinstance(bad, ChallengeRefusedError):
                raise
            raise ChallengeRefusedError(
                address, f"its payload does not decode ({bad.message})"
            ) from None
        try:
            offered = _scram.parse_server_first(server_first, client_nonce)
        except ScramError as bad:
            raise ChallengeRefusedError(address, str(bad)) from None
        derived = await self._keys_for(address, offered)
        message = _scram.auth_message(bare, server_first, offered.nonce)
        proof = _scram.client_proof(derived.keys, message)
        result = await transport.exchange(
            AUTH_PROOF, _document(_string("message", _scram.client_final(offered.nonce, proof)))
        )
        if result.opcode != opcodes.AUTH_OK:
            raise self._refused(result, address)
        info = self._accepted(address, derived.keys.server_key, message, result.payload)
        self._sighting = None
        return info

    def _accepted(
        self, address: str, server_key: bytes, message: bytes, payload: bytes
    ) -> LoginInfo:
        """Reads AUTH_OK: the server's proof first, and no other field until it checks."""
        try:
            fields = _decoded(payload)
        except errors.ProtocolError as bad:
            raise self._end(
                ServerProofError(
                    address, self.username, f"its AUTH_OK does not decode: {bad.message}"
                )
            ) from None
        server_final = fields.get("server_final")
        if not isinstance(server_final, str) or server_final == "":
            raise self._end(
                ServerProofError(address, self.username, "its AUTH_OK carries no server_final")
            )
        try:
            signature = _scram.parse_server_final(server_final)
        except ScramError as bad:
            raise self._end(ServerProofError(address, self.username, str(bad))) from None
        if not _scram.server_signature_checks(server_key, message, signature):
            raise self._end(
                ServerProofError(
                    address,
                    self.username,
                    "its server_final does not check against this login's keys",
                )
            )
        if fields.get("success") is not True:
            said = fields.get("message")
            raise LoginRefusedError(
                address, self.username, 0, said if isinstance(said, str) else "no reason given"
            )
        capabilities: object = fields.get("capabilities")
        version = fields.get("server_version")
        return LoginInfo(
            server_version=version if isinstance(version, str) else "",
            protocol_version=_int_of(fields.get("protocol_version")) or 0,
            capabilities=(
                [entry for entry in cast("list[object]", capabilities) if isinstance(entry, str)]
                if isinstance(capabilities, list)
                else []
            ),
            password_min_length=_int_of(fields.get("password_min_length")) or 0,
        )

    def _refused(self, reply: LoginFrame, address: str) -> errors.HoardDBError:
        """The error for an answer that is not the one the exchange waits for, and what it does to
        the login."""
        if reply.opcode == opcodes.AUTH_FAIL:
            reason = 1
            server_message = ""
            try:
                document = _decoded(reply.payload)
                raw = _int_of(document.get("reason"))
                reason = 1 if raw is None or raw <= 0 or raw > 0xFF else raw
                said = document.get("message")
                if isinstance(said, str):
                    server_message = said
            except errors.ProtocolError as bad:
                server_message = f"the AUTH_FAIL did not decode ({bad.message})"
            refused = LoginRefusedError(address, self.username, reason, server_message)
            if reason in _ENDING_REASONS:
                self._end(LoginEndedError(refused, self.username))
            elif reason == _RATE_LIMITED:
                self._held = (refused, self._now() + RATE_LIMITED_HOLD_SECONDS)
            return refused
        if reply.opcode == opcodes.ERROR:
            try:
                document = _decoded(reply.payload)
                code = _int_of(document.get("code"))
                said = document.get("message")
                detail = (
                    f"an error ({'no code' if code is None else code}): "
                    f"{said if isinstance(said, str) else ''}"
                )
            except errors.ProtocolError:
                detail = "an error that does not decode"
            return UnexpectedAuthReplyError(address, detail)
        name = opcodes.NAMES.get(reply.opcode, f"{reply.opcode:#04x}")
        return UnexpectedAuthReplyError(address, f"an unexpected {name} frame")

    async def _keys_for(self, address: str, offered: ScramChallenge) -> _Derived:
        derived = self._keys or await self._derive_once(offered)
        if _same_challenge(derived, offered):
            return derived
        raise self._foreign_salt(address, offered)

    async def _derive_once(self, offered: ScramChallenge) -> _Derived:
        """One derivation at a time: connections that arrive while it runs wait for its keys
        instead of starting their own, and one that is cancelled leaves it running for the
        others."""
        if self._deriving is None:
            task = asyncio.ensure_future(self._derive(offered))
            task.add_done_callback(self._derivation_done)
            self._deriving = task
        return await asyncio.shield(self._deriving)

    def _derivation_done(self, task: asyncio.Future[_Derived]) -> None:
        self._deriving = None
        if not task.cancelled():
            task.exception()  # read, so an error nobody awaits any more is not reported as lost

    async def _derive(self, offered: ScramChallenge) -> _Derived:
        if self._ended is not None:
            raise self._ended
        if self._keys is not None:
            return self._keys
        password = self._password
        if password is None:
            raise errors.ConfigError(
                f'No password for user "{self.username}"',
                code="INVALID_OPTIONS",
                operation="connect",
            )
        if self._on_derive is not None:
            self._on_derive()
        salted = await self._derive_salted(bytes(password), offered.salt, offered.params)
        derived = _Derived(
            salt=offered.salt,
            params=offered.params,
            keys=_scram.keys_from_salted_password(salted),
        )
        # Best effort: Python cannot wipe the str the caller passed, but the copy held here goes.
        password[:] = bytes(len(password))
        self._password = None
        self._keys = derived
        return derived

    def _foreign_salt(self, address: str, offered: ScramChallenge) -> errors.HoardDBError:
        """A node challenged with a salt this login did not derive at: lagging within the grace, a
        changed password after it."""
        now = self._now()
        seen = self._sighting
        if (
            seen is not None
            and _same_challenge(seen, offered)
            and (now - seen.at >= LAG_GRACE_SECONDS or seen.address != address)
        ):
            return self._end(PasswordChangedError(self.username))
        if seen is None or not _same_challenge(seen, offered):
            self._sighting = _Sighting(offered.salt, offered.params, address, now)
        return LaggingNodeError(address, self.username)

    def _end(self, reason: errors.HoardDBError) -> errors.HoardDBError:
        """Ends the login for good: every later exchange fails at ready(), and the password is
        dropped."""
        if self._ended is None:
            self._ended = reason
            if self._password is not None:
                self._password[:] = bytes(len(self._password))
            self._password = None
        return self._ended

    def __repr__(self) -> str:
        return f"RingLogin(user={self.username!r})"

    def __reduce__(self) -> NoReturn:
        raise TypeError("a RingLogin holds a password and is never pickled or copied")
