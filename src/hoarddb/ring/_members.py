# SPDX-License-Identifier: Apache-2.0
"""The members blob of a topology reply (and the witnesses blob, which has the same layout): the
count, then per member a state byte, a flags byte, the id, the data address and the client address,
each text behind a uvarint length. The members are listed by id bytes with no id twice, because the
rank indices of the slot table count in that order. Every length is checked against the bytes left
before anything is made from it, and every number is the shortest form of its varint."""

from __future__ import annotations

import ipaddress
import re
import unicodedata
from dataclasses import dataclass
from typing import Final, Literal

from hoarddb.ring._refusal import refuse_reply

# The state of a listed member; a joining or dead member is on neither list.
RingMemberState = Literal["active", "down", "leaving"]

_STATE_OF_BYTE: Final[dict[int, RingMemberState]] = {2: "active", 3: "down", 4: "leaving"}
VOTE_BIT: Final = 1
# The least a member row takes: state, flags and three one-byte lengths.
MEMBER_MIN_BYTES: Final = 6
MAX_TEXT: Final = 256
# The most members a table ranks: a rank index is two bytes in memory.
MAX_RING_MEMBERS: Final = 0xFFFF
_UVARINT_MAX_BYTES: Final = 10
_UINT64_MAX: Final = 2**64 - 1


@dataclass(frozen=True, slots=True)
class RingMember:
    """One member a topology reply lists. A witness is listed apart, is never ranked, and has the
    same fields."""

    id: str
    state: RingMemberState
    # Whether the member votes in the cluster state group (flags bit 0).
    votes: bool
    # The internode listener, never dialled by a driver.
    data_addr: str
    # The address a driver connects to; empty when the member published none.
    client_addr: str


def read_shortest_uvarint(data: bytes, at: int) -> tuple[int, int] | None:
    """Reads a uvarint that is the shortest form of its number, as (value, width), or None when it
    is cut short, longer than 10 bytes, past 64 bits or not the shortest. A table reads one for
    every rank of every slot, so a refusal is a None and not an exception."""
    value = 0
    for used in range(_UVARINT_MAX_BYTES):
        if at + used >= len(data):
            return None
        byte = data[at + used]
        value |= (byte & 0x7F) << (7 * used)
        if byte & 0x80:
            continue
        if (used > 0 and byte == 0) or value > _UINT64_MAX:
            return None
        return value, used + 1
    return None


def _plain_text(raw: bytes) -> str | None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return None if "\0" in text else text


def _read_text(blob: bytes, at: int, what: str, index: int, name: str) -> tuple[bytes, int]:
    """Reads one uvarint-prefixed text of at most MAX_TEXT bytes at ``at``; the bytes, and the
    bytes the prefix and the text take."""
    length = read_shortest_uvarint(blob, at)
    if length is None or length[0] > MAX_TEXT or length[0] > len(blob) - at - length[1]:
        raise refuse_reply(
            name,
            f"member {index}'s {what} is cut short, longer than {MAX_TEXT} bytes, or its length "
            "is not the shortest varint",
        )
    value, width = length
    return blob[at + width : at + width + value], width + value


def _decode_member(blob: bytes, at: int, index: int, name: str) -> tuple[RingMember, int]:
    if len(blob) - at < 2:
        raise refuse_reply(
            name, f"member {index} is cut short: its state and flags bytes are missing"
        )
    state_byte = blob[at]
    state = _STATE_OF_BYTE.get(state_byte)
    if state is None:
        raise refuse_reply(
            name,
            f"member {index} has state byte {state_byte}: a members list holds only active (2), "
            "down (3) and leaving (4)",
        )
    flags = blob[at + 1]
    if flags & ~VOTE_BIT:
        raise refuse_reply(
            name,
            f"member {index} sets flag bits 0x{flags & ~VOTE_BIT:x}, which this format reserves: "
            "only bit 0 (votes) is defined",
        )
    position = at + 2
    member_id, used = _read_text(blob, position, "id", index, name)
    position += used
    data_addr, used = _read_text(blob, position, "data address", index, name)
    position += used
    client_addr, used = _read_text(blob, position, "client address", index, name)
    position += used
    id_text = _plain_text(member_id)
    data_text = _plain_text(data_addr)
    client_text = _plain_text(client_addr)
    if id_text is None or id_text == "":
        raise refuse_reply(name, f"member {index} has an empty id or one that is not UTF-8")
    if data_text is None or data_text == "":
        raise refuse_reply(
            name,
            f"member {index} has an empty data address, or one that is not UTF-8 or holds a NUL "
            "byte",
        )
    if client_text is None:
        raise refuse_reply(
            name, f"member {index} has a client address that is not UTF-8 or holds a NUL byte"
        )
    member = RingMember(id_text, state, bool(flags & VOTE_BIT), data_text, client_text)
    return member, position - at


def decode_ring_members(blob: bytes, name: str = "members") -> list[RingMember]:
    """Reads a members blob, or a witnesses blob when ``name`` says so (the name is what a refusal
    calls the member of the reply). The members are sorted by id bytes with none twice, and
    nothing follows the last."""
    count = read_shortest_uvarint(blob, 0)
    if count is None:
        raise refuse_reply(name, "the member count is missing or is not the shortest varint")
    claimed, position = count
    if claimed > MAX_RING_MEMBERS:
        raise refuse_reply(
            name, f"{claimed} members are claimed and a table ranks at most {MAX_RING_MEMBERS}"
        )
    if claimed > (len(blob) - position) // MEMBER_MIN_BYTES:
        raise refuse_reply(
            name,
            f"{claimed} members are claimed but {len(blob) - position} bytes follow, and a member "
            f"takes at least {MEMBER_MIN_BYTES}",
        )
    members: list[RingMember] = []
    for index in range(claimed):
        member, used = _decode_member(blob, position, index, name)
        if members and members[-1].id.encode("utf-8") >= member.id.encode("utf-8"):
            raise refuse_reply(
                name,
                f'member "{member.id}" follows "{members[-1].id}": members are listed once each, '
                "sorted by id bytes, because a table's rank indices count in that order",
            )
        members.append(member)
        position += used
    if position != len(blob):
        raise refuse_reply(name, f"{len(blob) - position} bytes follow the last member")
    return members


_NOT_DIALLABLE: Final = re.compile(r"[@/%]")
_BRACKETED: Final = re.compile(r"^\[([^\]]*)\]:([^:]*)$")
_PLAIN: Final = re.compile(r"^([^:\[\]]*):([^:]*)$")
_PORT: Final = re.compile(r"^[0-9]{1,5}$")


_BYTE_ORDER_MARK: Final = chr(0xFEFF)


def _is_blank_or_control(address: str) -> bool:
    """Whether the address holds whitespace (the byte order mark counts, as a regular expression
    of other languages counts it) or a control character."""
    return any(
        char.isspace() or char == _BYTE_ORDER_MARK or unicodedata.category(char) == "Cc"
        for char in address
    )


def _is_wildcard(host: str) -> bool:
    """Whether a host is the unspecified IP address (0.0.0.0, ::, or the mapped form of 0.0.0.0)."""
    try:
        parsed = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(parsed, ipaddress.IPv6Address) and parsed.ipv4_mapped is not None:
        return parsed.ipv4_mapped.is_unspecified
    return parsed.is_unspecified


def dial_address(member: RingMember) -> str:
    """The address a driver dials for a member: its client address, and "" when that is not a
    usable host and port. The data address is the node's internode listener and does not speak the
    driver protocol, so it is never dialled. A usable address has a host and a numeric port from 1
    to 65535, no space, control character, user info, path or zone, and is no wildcard address."""
    address = member.client_addr
    if (
        address == ""
        or len(address.encode("utf-8")) > MAX_TEXT
        or _is_blank_or_control(address)
        or _NOT_DIALLABLE.search(address)
    ):
        return ""
    split = _BRACKETED.match(address) or _PLAIN.match(address)
    if split is None:
        return ""
    host, port = split.groups()
    if host == "" or not _PORT.match(port) or not 1 <= int(port) <= 65535:
        return ""
    if _is_wildcard(host):
        return ""
    return address
