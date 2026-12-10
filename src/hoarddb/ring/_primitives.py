# SPDX-License-Identifier: Apache-2.0
"""The small pieces every ring payload is built from: the 20-byte prologue, the 40-byte header, the
encoded string id and the uvarint the member and slot tables use. Hand-written from clients/wire
(ringkeyed.go, opcodec.go) and held to the frozen ring-inputs rows byte for byte."""

from __future__ import annotations

import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, NamedTuple, cast

from hoarddb.ring._constants import LIMIT
from hoarddb.ring._refusal import refuse_bytes, refuse_request

PROLOGUE_LEN: Final = 20
HEADER_LEN: Final = LIMIT["HeaderLen"]
# An id's most encoded bytes: the tag, each zero as two bytes, and the 00 00 end.
MAX_ID_BYTES: Final = LIMIT["MaxEncodedID"]
# The tag of a string document id; the only id this driver writes.
STRING_ID_TAG: Final = 0x50
UINT64_MAX: Final = 2**64 - 1
UINT32_MAX: Final = 2**32 - 1
INT64_MAX: Final = 2**63 - 1


def utf8(text: object) -> bytes | None:
    """The UTF-8 bytes of a string, or None when it is not a string or holds a lone surrogate (which
    has no UTF-8 form, so the wire would carry a replacement character)."""
    if not isinstance(text, str):
        return None
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError:
        return None


def as_bytes(value: object) -> bytes | None:
    """The bytes of a bytes, bytearray or memoryview, else None."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, memoryview):
        return value.tobytes()
    return None


def as_sequence(value: object) -> Sequence[Any] | None:
    """``value`` when it is a list or a tuple (the two forms of an array), else None."""
    if isinstance(value, list | tuple):
        return cast("Sequence[Any]", value)
    return None


def as_mapping(value: object) -> Mapping[Any, Any] | None:
    """``value`` when it is a mapping (the form of a document), else None."""
    if isinstance(value, Mapping):
        return value  # pyright: ignore[reportUnknownVariableType]
    return None


def describe(value: object) -> str:
    """A value as a refusal quotes it: short, never a whole document."""
    if isinstance(value, str):
        return repr(value[:40] + "..." if len(value) > 40 else value)
    if value is None or isinstance(value, bool | int | float):
        return repr(value)
    if isinstance(value, datetime):
        return "a datetime"
    if as_sequence(value) is not None:
        return "an array"
    raw = as_bytes(value)
    if raw is not None:
        return f"{len(raw)} bytes"
    return "an object" if as_mapping(value) is not None else f"a {type(value).__name__}"


def as_int(value: object) -> int | None:
    """``value`` when it is an int (a bool is not one here), else None."""
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def as_finite_float(value: object) -> float | None:
    """``value`` when it is a float that is not NaN or infinite, else None."""
    if isinstance(value, float) and value - value == 0:
        return value
    return None


def counter(value: object, what: str, maximum: int) -> int:
    """A whole number a counter can hold, or the refusal naming ``what``. A bool is not a number
    here, and a float is not a whole number even when it has no fraction: Python has an int."""
    whole = as_int(value)
    if whole is None:
        raise refuse_request(
            f"{what} is {value!r}, which is not a whole number. Send a counter from 0 as an int"
        )
    if whole < 0 or whole > maximum:
        raise refuse_request(f"{what} is {whole}, outside 0 to {maximum}. Send a counter from 0")
    return whole


@dataclass(frozen=True, slots=True)
class Prologue:
    """The client prologue at the head of every RING_KEYED payload."""

    # The epoch of the client's table; 0 asks the node to route.
    epoch: int
    # Informational; 0 asks the node to route.
    state_seq: int
    # Bounds the owner's write-concern wait; 0 means no deadline.
    deadline_ms: int


_PROLOGUE = struct.Struct(">QQI")


def encode_prologue(prologue: Prologue) -> bytes:
    """[epoch:8 BE][state_seq:8 BE][deadline_ms:4 BE]."""
    return _PROLOGUE.pack(
        counter(prologue.epoch, "epoch", UINT64_MAX),
        counter(prologue.state_seq, "state_seq", UINT64_MAX),
        counter(prologue.deadline_ms, "deadline_ms", UINT32_MAX),
    )


def decode_prologue(data: bytes) -> Prologue:
    """Reads the prologue of a payload."""
    if len(data) < PROLOGUE_LEN:
        raise refuse_bytes(f"a prologue is {PROLOGUE_LEN} bytes and this one is {len(data)}")
    epoch, state_seq, deadline_ms = _PROLOGUE.unpack_from(data, 0)
    return Prologue(epoch=epoch, state_seq=state_seq, deadline_ms=deadline_ms)


@dataclass(frozen=True, slots=True)
class Header:
    """What a keyed request names about the bucket it was formed against."""

    bucket_id: int
    decl_version: int
    schema_seen: int


_HEADER = struct.Struct(">Qqq")


def encode_header(header: Header) -> bytes:
    """[bucket id:8][declaration version:8][schema version seen:8][prevEnd:16]. A client never
    sends prevEnd (the ordering node stamps epoch openers), so its 16 bytes are zero."""
    packed = _HEADER.pack(
        counter(header.bucket_id, "the bucket id", UINT64_MAX),
        counter(header.decl_version, "the declaration version", INT64_MAX),
        counter(header.schema_seen, "the schema version seen", INT64_MAX),
    )
    return packed + bytes(HEADER_LEN - len(packed))


def encode_string_id(text: str) -> bytes:
    """The key-component encoding of a string id: the tag 0x50, the bytes with each 0x00 written as
    00 FF, then 00 00. The id must be well-formed text and at most 1024 bytes encoded."""
    raw = utf8(text)
    if raw is None:
        raise refuse_request(
            "a document id must be text that is valid UTF-8. Send the id as a string"
        )
    out = bytes([STRING_ID_TAG]) + raw.replace(b"\x00", b"\x00\xff") + b"\x00\x00"
    if len(out) > MAX_ID_BYTES:
        raise refuse_request(
            f"this id takes {len(out)} bytes encoded, over the {MAX_ID_BYTES} an id may take "
            "(each zero byte takes two). Use a shorter id"
        )
    return out


class StringId(NamedTuple):
    """A string id and the bytes it took."""

    id: str
    width: int


def decode_string_id(data: bytes, at: int = 0) -> StringId:
    """Reads one string id from ``at`` and the bytes it took; what follows is the next member's."""
    if at >= len(data):
        raise refuse_bytes("an id is missing")
    if data[at] != STRING_ID_TAG:
        raise refuse_bytes(
            f"an id starts with tag 0x{data[at]:02x}, and only the string tag 0x50 is supported"
        )
    decoded = bytearray()
    index = at + 1
    while index < len(data):
        if index - at + 2 > MAX_ID_BYTES:
            raise refuse_bytes(f"an id has no end within the {MAX_ID_BYTES} bytes it may take")
        byte = data[index]
        if byte != 0x00:
            decoded.append(byte)
            index += 1
            continue
        if index + 1 >= len(data):
            raise refuse_bytes("an id ends after a zero byte")
        following = data[index + 1]
        if following == 0x00:
            try:
                text = decoded.decode("utf-8")
            except UnicodeDecodeError:
                raise refuse_bytes("an id is not valid UTF-8") from None
            return StringId(text, index + 2 - at)
        if following != 0xFF:
            raise refuse_bytes(
                f"a zero byte in an id is followed by 0x{following:02x}, not 00 or FF"
            )
        decoded.append(0x00)
        index += 2
    raise refuse_bytes("an id has no 00 00 end")


def encode_uvarint(value: int) -> bytes:
    """The shortest uvarint of a number up to 64 bits: seven bits a byte, low first, the high bit
    set while more follow."""
    whole = as_int(value)
    if whole is None or whole < 0 or whole > UINT64_MAX:
        raise refuse_request(
            f"{value!r} is not a whole number from 0 to 2^64-1, which is what a uvarint holds"
        )
    out = bytearray()
    rest = whole
    while rest >= 0x80:
        out.append((rest & 0x7F) | 0x80)
        rest >>= 7
    out.append(rest)
    return bytes(out)


class Uvarint(NamedTuple):
    """A number read from a uvarint and the bytes it took."""

    value: int
    width: int


def read_uvarint(data: bytes, at: int) -> Uvarint:
    """Reads a uvarint that is the shortest form of its number, from ``at``, up to 64 bits.

    Python ints do not overflow, so there is no 2^53 rule as in the Node driver; the range check
    is the wire's own, 0 to 2^64-1.
    """
    value = 0
    for used in range(10):
        if at + used >= len(data):
            raise refuse_bytes("a uvarint is cut off")
        byte = data[at + used]
        value |= (byte & 0x7F) << (7 * used)
        if byte & 0x80:
            continue
        if used > 0 and byte == 0:
            raise refuse_bytes("a uvarint is not the shortest form of its number")
        if value > UINT64_MAX:
            raise refuse_bytes("a uvarint is past 64 bits")
        return Uvarint(value, used + 1)
    raise refuse_bytes("a uvarint is longer than 10 bytes")


# The tags of the fixed-width key components and how many bytes each takes, the tag included.
_FIXED_COMPONENT_WIDTH: Final = {0x10: 1, 0x20: 2, 0x30: 18, 0x40: 9, 0x70: 13}
_BINARY_ID_TAG: Final = 0x60


def encoded_component_width(data: bytes, at: int = 0) -> int:
    """How many bytes the key component that starts at ``at`` takes, for any of the seven tags a
    document id can have. A string or binary component ends at its 00 00, with each zero inside
    written 00 FF; the others have a fixed width. A component this cannot step over is refused
    naming why."""
    if at >= len(data):
        raise refuse_bytes("an empty key component")
    tag = data[at]
    if tag in (STRING_ID_TAG, _BINARY_ID_TAG):
        index = at + 1
        while index < len(data):
            if data[index] != 0x00:
                index += 1
                continue
            if index + 1 >= len(data):
                break
            following = data[index + 1]
            if following == 0x00:
                return index + 2 - at
            if following != 0xFF:
                raise refuse_bytes(
                    f"a key component of tag 0x{tag:x} has a 0x00 followed by 0x{following:02x}, "
                    "which no encoder writes"
                )
            index += 2
        raise refuse_bytes(f"a key component of tag 0x{tag:x} has no terminator")
    width = _FIXED_COMPONENT_WIDTH.get(tag)
    if width is None:
        raise refuse_bytes(f"unknown key component tag 0x{tag:02x}")
    if len(data) - at < width:
        raise refuse_bytes(
            f"a key component of tag 0x{tag:x} is {len(data) - at} bytes, want {width}"
        )
    return width
