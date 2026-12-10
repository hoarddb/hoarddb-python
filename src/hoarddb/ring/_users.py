# SPDX-License-Identifier: Apache-2.0
"""The seven user commands (create_user, alter_user, drop_user, grant_role, revoke_role, show_users
and describe_user). Their members are written one by one and have no document table in
ring-constants.json, so this module is the canonical layout of the wire's user documents
(clients/wire/ringusers.go): member order, each member's type, absent rather than written as a
default, and the credential the client derives from a password and never sends. The Go driver's
users.go is the reference.
"""

from __future__ import annotations

import secrets
import struct
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

from hoarddb.ring._argon2 import derive_salted_password
from hoarddb.ring._canonical import elements_of
from hoarddb.ring._constants import LIMIT, WORDS
from hoarddb.ring._primitives import describe
from hoarddb.ring._refusal import refuse_bytes, refuse_request
from hoarddb.ring._scram import ScramParams, keys_from_salted_password

COMMAND: Final = WORDS["admin_command"]
MAX_NAME: Final = LIMIT["MaxName"]
MAX_USERS: Final = LIMIT["MaxUsers"]
MAX_GRANTS: Final = LIMIT["MaxUserGrants"]
MAX_RESULT: Final = LIMIT["MaxUserResult"]
MAX_BODY: Final = 8 << 10
SALT_LEN: Final = LIMIT["CredentialSaltLen"]
MIN_SALT_LEN: Final = LIMIT["MinSaltLen"]
MAX_SALT_LEN: Final = LIMIT["MaxSaltLen"]
KEY_LEN: Final = LIMIT["ScramKeyLen"]
MEMORY_KIB: Final = LIMIT["CredentialMemoryKiB"]
ITERATIONS: Final = LIMIT["CredentialIterations"]
PARALLELISM: Final = LIMIT["CredentialParallelism"]
ALGO: Final = str(WORDS["credential_algo"]["CredentialAlgo"])
_MAX_ARGON2_FACTOR: Final = 2**32 - 1
_MAX_ARGON2_THREADS: Final = 255

# The member order of each command, after cmd.
_MEMBERS: Final[dict[str, tuple[str, ...]]] = {
    COMMAND["AdminCreateUser"]: ("name", "expect_drop_seq", "roles", "credential"),
    COMMAND["AdminAlterUser"]: ("name", "expect_seq", "credential", "enabled", "roles"),
    COMMAND["AdminDropUser"]: ("name", "expect_seq"),
    COMMAND["AdminGrantRole"]: ("name", "expect_seq", "role", "db"),
    COMMAND["AdminRevokeRole"]: ("name", "expect_seq", "role", "db"),
    COMMAND["AdminShowUsers"]: (),
    COMMAND["AdminDescribeUser"]: ("name",),
}
_CHANGES: Final = tuple(
    COMMAND[name]
    for name in (
        "AdminCreateUser",
        "AdminAlterUser",
        "AdminDropUser",
        "AdminGrantRole",
        "AdminRevokeRole",
    )
)


@dataclass(frozen=True, slots=True)
class RingUserGrant:
    """One role on one database; ``db`` ``*`` is every database."""

    role: str
    db: str


@dataclass(frozen=True, slots=True)
class RingUserCredential:
    """The credential a client derives from a password: only the stored and server keys leave the
    process, and neither logs in."""

    algo: str
    salt: bytes
    stored_key: bytes
    server_key: bytes
    memory: int
    iterations: int
    parallelism: int


@dataclass(frozen=True, slots=True)
class RingUserCommand:
    """The members one user command carries. Which members a command takes is the wire's table; a
    member a command does not take is refused rather than dropped."""

    name: str = ""
    expect_seq: int | None = None
    expect_drop_seq: int | None = None
    credential: RingUserCredential | None = None
    enabled: bool | None = None
    roles: tuple[RingUserGrant, ...] | None = None
    grant: RingUserGrant | None = None


@dataclass(frozen=True, slots=True)
class RingUserChange:
    """What alter_user changes: one or more of a new password, the enabled flag and the whole role
    list (an empty list removes every grant). ``expect_seq`` is the revision the caller last read;
    the server refuses the change CONFLICT when the account has changed since."""

    password: str | None = None
    enabled: bool | None = None
    roles: tuple[RingUserGrant, ...] | None = None
    expect_seq: int | None = None


@dataclass(frozen=True, slots=True)
class RingUserResult:
    """The answer to a user change: the account's revision after it and the server's line."""

    revision: int
    result: str


@dataclass(frozen=True, slots=True)
class RingUserInfo:
    """An account as the server reports it, never with credential material."""

    name: str
    roles: tuple[RingUserGrant, ...]
    enabled: bool
    # Moves when the password changes or the account is disabled, which ends the account's
    # sessions.
    login_generation: int
    created_ms: int
    password_changed_ms: int
    # What a later change of this account passes as expect_seq.
    revision: int


@dataclass(frozen=True, slots=True)
class RingUserList:
    """Every account, the user store's revision and its drop fence."""

    users: tuple[RingUserInfo, ...]
    revision: int
    # What the next create_user passes as expect_drop_seq.
    drop_seq: int


@dataclass(frozen=True, slots=True)
class RingUserDescription:
    """One account and the store's drop fence."""

    user: RingUserInfo
    drop_seq: int


# ---- writing ------------------------------------------------------------------------------------


def _document(elements: list[bytes]) -> bytes:
    body = b"".join(elements) + b"\x00"
    return struct.pack("<i", 4 + len(body)) + body


def _element(kind: int, name: str, value: bytes) -> bytes:
    return bytes([kind]) + name.encode("utf-8") + b"\x00" + value


def _text_value(text: str) -> bytes:
    raw = text.encode("utf-8")
    return struct.pack("<i", len(raw) + 1) + raw + b"\x00"


def _string(name: str, text: str) -> bytes:
    return _element(0x02, name, _text_value(text))


def _int64(name: str, value: int) -> bytes:
    return _element(0x12, name, struct.pack("<q", value))


def _int32(name: str, value: int) -> bytes:
    return _element(0x10, name, struct.pack("<i", value))


def _boolean(name: str, value: bool) -> bytes:
    return _element(0x08, name, b"\x01" if value else b"\x00")


def _binary(name: str, raw: bytes) -> bytes:
    return _element(0x05, name, struct.pack("<i", len(raw)) + b"\x00" + raw)


def _arrayn(elements: list[bytes]) -> bytes:
    return _document([_element(0x03, str(index), item) for index, item in enumerate(elements)])


def _array(name: str, elements: list[bytes]) -> bytes:
    return _element(0x04, name, _arrayn(elements))


def _grant_bytes(grant: RingUserGrant) -> bytes:
    return _document([_string("role", grant.role), _string("db", grant.db)])


def _credential_bytes(credential: RingUserCredential) -> bytes:
    inner = (
        _string("algo", credential.algo)
        + _binary("salt", credential.salt)
        + _binary("stored_key", credential.stored_key)
        + _binary("server_key", credential.server_key)
        + _int64("memory", credential.memory)
        + _int64("iterations", credential.iterations)
        + _int32("parallelism", credential.parallelism)
    )
    return _element(0x03, "credential", _document([inner]))


def _text(member: str, value: object) -> str:
    if not isinstance(value, str):
        raise refuse_request(f"{member} is {describe(value)} and it is text. Send the name")
    raw = value.encode("utf-8")
    if not 1 <= len(raw) <= MAX_NAME:
        raise refuse_request(
            f"{member} is {len(raw)} bytes and it is 1 to {MAX_NAME}. Send it as 'show users' "
            "lists it"
        )
    if any(ord(character) < 0x20 or ord(character) == 0x7F for character in value):
        raise refuse_request(
            f"{member} holds a control character, which none may hold. Send printable characters"
        )
    return value


def _grants(member: str, grants: Sequence[RingUserGrant]) -> list[bytes]:
    if len(grants) > MAX_GRANTS:
        raise refuse_request(
            f"{member} holds {len(grants)} grants and at most {MAX_GRANTS} are taken. Send fewer "
            "grants"
        )
    out: list[bytes] = []
    for grant in grants:
        out.append(
            _grant_bytes(RingUserGrant(role=_text("role", grant.role), db=_text("db", grant.db)))
        )
    return out


def _whole(member: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise refuse_request(
            f"{member} is {describe(value)} and the wire holds an int64. Send a whole number"
        )
    return value


def _check_credential(credential: RingUserCredential) -> None:
    if credential.algo != ALGO:
        raise refuse_request(
            f"credential algo is {credential.algo[:64]!r} and only {ALGO!r} is taken. Derive with "
            "Argon2id on the client and send the salt, stored_key and server_key, never the "
            "password or the Argon2id output"
        )
    if not MIN_SALT_LEN <= len(credential.salt) <= MAX_SALT_LEN:
        raise refuse_request(
            f"credential salt is {len(credential.salt)} bytes and it is {MIN_SALT_LEN} to "
            f"{MAX_SALT_LEN}. Draw a fresh random salt for every credential"
        )
    if len(credential.stored_key) != KEY_LEN:
        raise refuse_request(
            f"credential stored_key is {len(credential.stored_key)} bytes and it is {KEY_LEN} "
            "(SHA-256 of ClientKey)"
        )
    if len(credential.server_key) != KEY_LEN:
        raise refuse_request(
            f"credential server_key is {len(credential.server_key)} bytes and it is {KEY_LEN} "
            '(HMAC-SHA256 of the Argon2id output and "Server Key")'
        )
    if not 1 <= credential.memory <= _MAX_ARGON2_FACTOR:
        raise refuse_request(
            f"credential memory is {credential.memory} KiB and it is 1 to {_MAX_ARGON2_FACTOR}"
        )
    if not 1 <= credential.iterations <= _MAX_ARGON2_FACTOR:
        raise refuse_request(
            f"credential iterations is {credential.iterations} and it is 1 to {_MAX_ARGON2_FACTOR}"
        )
    if not 1 <= credential.parallelism <= _MAX_ARGON2_THREADS:
        raise refuse_request(
            f"credential parallelism is {credential.parallelism} and it is 1 to "
            f"{_MAX_ARGON2_THREADS}"
        )


def encode_user_command(command: str, user: RingUserCommand) -> bytes:
    """The canonical bytes of one user command, or the local refusal naming what to send instead.
    A password is never here: only the credential derived from it."""
    members = _MEMBERS.get(command)
    if members is None:
        raise refuse_request(f"{command} is not a user command. Send one of {', '.join(_MEMBERS)}")
    if command == COMMAND["AdminShowUsers"]:
        if any(
            (
                user.name,
                user.expect_seq is not None,
                user.expect_drop_seq is not None,
                user.credential is not None,
                user.enabled is not None,
                user.roles is not None,
                user.grant is not None,
            )
        ):
            raise refuse_request(
                "show_users takes no member besides cmd. Remove the account members"
            )
        return _document([_string("cmd", command)])
    taken = {
        "expect_seq": user.expect_seq is not None,
        "expect_drop_seq": bool(user.expect_drop_seq),
        "credential": user.credential is not None,
        "enabled": user.enabled is not None,
        "roles": user.roles is not None,
        "role": user.grant is not None,
    }
    for member, present in taken.items():
        if present and member not in members:
            raise refuse_request(
                f"{command} takes only {', '.join(members)} and cmd, and this request also sets "
                f"{member}. Remove {member}"
            )
    elements = [_string("cmd", command), _string("name", _text("name", user.name))]
    if user.expect_seq is not None:
        seq = _whole("expect_seq", user.expect_seq)
        if seq < 0:
            raise refuse_request(
                f"expect_seq is {seq} and a revision is 0 or more. Send the revision the last "
                "read of the user returned, or leave expect_seq out"
            )
        elements.append(_int64("expect_seq", seq))
    if command == COMMAND["AdminCreateUser"]:
        if user.roles is None:
            raise refuse_request(
                "create_user needs roles: send the account's roles as an array of {role, db}, "
                "empty for none"
            )
        if user.credential is None:
            raise refuse_request(
                "create_user needs the credential derived from the password. Call create_user "
                "with the password"
            )
        drop_seq = _whole("expect_drop_seq", user.expect_drop_seq or 0)
        if drop_seq < 0:
            raise refuse_request(
                f"expect_drop_seq is {drop_seq} and it is 0 or more. Send user_drop_seq from the "
                "last show_users or describe_user reply"
            )
        elements.append(_int64("expect_drop_seq", drop_seq))
        elements.append(_array("roles", _grants("roles", user.roles)))
        _check_credential(user.credential)
        elements.append(_credential_bytes(user.credential))
    elif command == COMMAND["AdminAlterUser"]:
        if user.credential is None and user.enabled is None and user.roles is None:
            raise refuse_request(
                "alter_user changes nothing: send a new password, enabled, or the whole role list"
            )
        if user.credential is not None:
            _check_credential(user.credential)
            elements.append(_credential_bytes(user.credential))
        if user.enabled is not None:
            elements.append(_boolean("enabled", user.enabled))
        if user.roles is not None:
            elements.append(_array("roles", _grants("roles", user.roles)))
    elif command in (COMMAND["AdminGrantRole"], COMMAND["AdminRevokeRole"]):
        if user.grant is None:
            raise refuse_request(
                f"{command} needs a role and a database. Send grant=RingUserGrant(role, db)"
            )
        role = _text("role", user.grant.role)
        database = _text("db", user.grant.db)
        elements.append(_string("role", role))
        elements.append(_string("db", database))
    body = _document(elements)
    if len(body) > MAX_BODY:
        raise refuse_request(
            f"a {command} request is {len(body)} bytes and at most {MAX_BODY} are taken. Send "
            "fewer or shorter role and database names"
        )
    return body


async def derive_credential(password: str) -> RingUserCredential:
    """The credential of ``password`` with a fresh random salt: the stored and server keys of
    scram-argon2id. Only those leave the process; the Argon2id output, which would log in, is
    dropped here."""
    if password == "":
        raise refuse_request(
            "the password is empty. Pass the password the account will log in with"
        )
    salt = secrets.token_bytes(SALT_LEN)
    salted = b""
    try:
        salted = await derive_salted_password(
            password.encode("utf-8"),
            salt,
            ScramParams(iterations=ITERATIONS, memory_kib=MEMORY_KIB, parallelism=PARALLELISM),
        )
        keys = keys_from_salted_password(salted)
        return RingUserCredential(
            algo=ALGO,
            salt=salt,
            stored_key=keys.stored_key,
            server_key=keys.server_key,
            memory=MEMORY_KIB,
            iterations=ITERATIONS,
            parallelism=PARALLELISM,
        )
    finally:
        # The Argon2id output would log in; nothing keeps it once the keys are made.
        salted = b""


# ---- reading ------------------------------------------------------------------------------------

_STRING: Final = 0x02
_DOCUMENT: Final = 0x03
_ARRAY: Final = 0x04
_BOOL: Final = 0x08
_INT64: Final = 0x12


def _members_of(data: bytes, expected: Sequence[tuple[str, int]], where: str) -> dict[str, bytes]:
    """The top-level members of one user document by name, in the exact order, each of its stated
    type, with no member outside ``expected``: the layout the wire module writes is the only one
    it reads."""
    elements = elements_of(data, where)
    layout = [name for name, _ in expected]
    names = [element.name for element in elements]
    if names != layout:
        raise refuse_bytes(
            f"{where} is {', '.join(layout)} and nothing else: the server sent {', '.join(names)}"
        )
    for element, (name, kind) in zip(elements, expected, strict=True):
        if element.type != kind:
            raise refuse_bytes(
                f"{where}.{name} has BSON type 0x{element.type:02x} and the wire writes "
                f"0x{kind:02x}"
            )
    return {
        element.name: data[element.start : element.start + element.width] for element in elements
    }


def _string_value(raw: bytes, where: str) -> str:
    if len(raw) < 5 or raw[-1] != 0 or struct.unpack_from("<i", raw, 0)[0] + 4 != len(raw):
        raise refuse_bytes(f"{where} is not a well-formed string")
    try:
        return raw[4:-1].decode("utf-8")
    except UnicodeDecodeError:
        raise refuse_bytes(f"{where} is not valid UTF-8") from None


def _int_value(raw: bytes, where: str) -> int:
    if len(raw) != 8:
        raise refuse_bytes(f"{where} is {len(raw)} bytes and an int64 is 8")
    return int.from_bytes(raw, "little", signed=True)


def _bool_value(raw: bytes, where: str) -> bool:
    if len(raw) != 1 or raw[0] not in (0, 1):
        raise refuse_bytes(f"{where} is a boolean written as {raw!r}, not 0 or 1")
    return raw[0] == 1


def _grants_value(raw: bytes, where: str) -> tuple[RingUserGrant, ...]:
    elements = elements_of(raw, where)
    if len(elements) > MAX_GRANTS:
        raise refuse_bytes(f"{where} holds {len(elements)} grants and at most {MAX_GRANTS}")
    grants: list[RingUserGrant] = []
    for index, element in enumerate(elements):
        inner = _members_of(
            raw[element.start : element.start + element.width],
            (("role", _STRING), ("db", _STRING)),
            f"{where}[{index}]",
        )
        grants.append(
            RingUserGrant(
                _text(f"{where}[{index}].role", _string_value(inner["role"], "role")),
                _text(f"{where}[{index}].db", _string_value(inner["db"], "db")),
            )
        )
    return tuple(grants)


def _row_of(raw: bytes, where: str) -> RingUserInfo:
    members = _members_of(
        raw,
        (
            ("name", _STRING),
            ("roles", _ARRAY),
            ("enabled", _BOOL),
            ("login_generation", _INT64),
            ("created_ms", _INT64),
            ("password_changed_ms", _INT64),
            ("revision", _INT64),
        ),
        where,
    )
    row = RingUserInfo(
        name=_text(f"{where}.name", _string_value(members["name"], f"{where}.name")),
        roles=_grants_value(members["roles"], f"{where}.roles"),
        enabled=_bool_value(members["enabled"], f"{where}.enabled"),
        login_generation=_int_value(members["login_generation"], f"{where}.login_generation"),
        created_ms=_int_value(members["created_ms"], f"{where}.created_ms"),
        password_changed_ms=_int_value(
            members["password_changed_ms"], f"{where}.password_changed_ms"
        ),
        revision=_int_value(members["revision"], f"{where}.revision"),
    )
    for member in ("login_generation", "created_ms", "password_changed_ms", "revision"):
        if getattr(row, member) < 0:
            raise refuse_bytes(f"{where}.{member} is {getattr(row, member)} and it is 0 or more")
    if _row_bytes(row) != raw:
        raise refuse_bytes(
            f"{where} is not the canonical layout of an account (members in order, none "
            "duplicated or extra, the stated types)"
        )
    return row


def _row_bytes(row: RingUserInfo) -> bytes:
    return _document(
        [
            _string("name", row.name),
            _array("roles", [_grant_bytes(grant) for grant in row.roles]),
            _boolean("enabled", row.enabled),
            _int64("login_generation", row.login_generation),
            _int64("created_ms", row.created_ms),
            _int64("password_changed_ms", row.password_changed_ms),
            _int64("revision", row.revision),
        ]
    )


def decode_user_result(payload: bytes, command: str | None = None) -> RingUserResult:
    """Reads the reply to create_user, alter_user, drop_user, grant_role or revoke_role. With no
    ``command`` any of the five is accepted, and the reply's own cmd is checked to be one."""
    members = _members_of(
        payload,
        (("cmd", _STRING), ("name", _STRING), ("revision", _INT64), ("result", _STRING)),
        "a user change reply",
    )
    answered = _string_value(members["cmd"], "cmd")
    if answered not in _CHANGES:
        raise refuse_bytes(
            f"asked a user change and the server answered {answered}. Check that the server is a "
            "hoarddb server of this version"
        )
    if command is not None and answered != command:
        raise refuse_bytes(
            f"asked {command} and the server answered {answered}. Check that the server is a "
            "hoarddb server of this version"
        )
    _text("a user change reply's name", _string_value(members["name"], "name"))
    result = _string_value(members["result"], "result")
    if not 1 <= len(result.encode("utf-8")) <= MAX_RESULT:
        raise refuse_bytes(
            f"a user change reply's result is {len(result.encode('utf-8'))} bytes and it is one "
            f"line of 1 to {MAX_RESULT} bytes of printable UTF-8"
        )
    if any(ord(character) < 0x20 or ord(character) == 0x7F for character in result):
        raise refuse_bytes("a user change reply's result holds a control character")
    revision = _int_value(members["revision"], "revision")
    if revision < 0:
        raise refuse_bytes(f"a user change reply has revision {revision} and it is 0 or more")
    return RingUserResult(revision=revision, result=result)


def decode_user_list(payload: bytes) -> RingUserList:
    """Reads the reply to show_users."""
    members = _members_of(
        payload,
        (
            ("cmd", _STRING),
            ("revision", _INT64),
            ("user_drop_seq", _INT64),
            ("users", _ARRAY),
        ),
        "a show_users reply",
    )
    answered = _string_value(members["cmd"], "cmd")
    if answered != COMMAND["AdminShowUsers"]:
        raise refuse_bytes(
            f"asked show_users and the server answered {answered}. Check that the server is a "
            "hoarddb server of this version"
        )
    revision = _int_value(members["revision"], "revision")
    drop_seq = _int_value(members["user_drop_seq"], "user_drop_seq")
    if revision < 0 or drop_seq < 0:
        raise refuse_bytes(
            f"a show_users reply has revision {revision} and user_drop_seq {drop_seq}, each 0 or "
            "more"
        )
    elements = elements_of(members["users"], "users")
    if len(elements) > MAX_USERS:
        raise refuse_bytes(
            f"a show_users reply holds {len(elements)} users and a store holds at most {MAX_USERS}"
        )
    rows = tuple(
        _row_of(members["users"][element.start : element.start + element.width], f"users[{index}]")
        for index, element in enumerate(elements)
    )
    return RingUserList(users=rows, revision=revision, drop_seq=drop_seq)


def decode_user_description(payload: bytes) -> RingUserDescription:
    """Reads the reply to describe_user."""
    members = _members_of(
        payload,
        (("cmd", _STRING), ("user_drop_seq", _INT64), ("user", _DOCUMENT)),
        "a describe_user reply",
    )
    answered = _string_value(members["cmd"], "cmd")
    if answered != COMMAND["AdminDescribeUser"]:
        raise refuse_bytes(
            f"asked describe_user and the server answered {answered}. Check that the server is a "
            "hoarddb server of this version"
        )
    drop_seq = _int_value(members["user_drop_seq"], "user_drop_seq")
    if drop_seq < 0:
        raise refuse_bytes(
            f"a describe_user reply has user_drop_seq {drop_seq} and it is 0 or more"
        )
    return RingUserDescription(user=_row_of(members["user"], "user"), drop_seq=drop_seq)
