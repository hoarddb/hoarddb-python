# SPDX-License-Identifier: Apache-2.0
"""Value classes: the BSON type a declared type word writes for a Python value, as one type byte
followed by the bytes of the value (the form a keyed write carries for a field). The server stores
the sender's width and no vector checks the choice, so the rule here is the design's table, pinned
by the type byte each word writes:

  int32   an int in int32 range, Int32; anything else is refused
  int     an int in int64 range, Int32 when it fits and Int64 when it does not
  double  any finite float, or an int a float holds exactly; Double always
  number, any, and the values inside object and array: an int is Int32 when it fits and Int64
          when it does not, a float is Double, a Decimal or decimal_value(text) is Decimal128

Python has one int that never overflows, so the Node driver's 2^53 refusal is the int64 range
check here, and a float is always a Double (a float with no fraction is still a float: it is
refused for an int field, which says to send an int).
"""

from __future__ import annotations

import re
import struct
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Final, cast

from hoarddb._bson import decimal128
from hoarddb.ring._constants import TYPE_WORDS
from hoarddb.ring._primitives import (
    as_bytes,
    as_finite_float,
    as_int,
    as_mapping,
    as_sequence,
    describe,
    utf8,
)
from hoarddb.ring._refusal import refuse_request

# The BSON type bytes this module writes.
T_DOUBLE: Final = 0x01
T_STRING: Final = 0x02
T_DOCUMENT: Final = 0x03
T_ARRAY: Final = 0x04
T_BINARY: Final = 0x05
T_OBJECTID: Final = 0x07
T_BOOL: Final = 0x08
T_DATETIME: Final = 0x09
T_NULL: Final = 0x0A
T_REGEX: Final = 0x0B
T_INT32: Final = 0x10
T_TIMESTAMP: Final = 0x11
T_INT64: Final = 0x12
T_DECIMAL: Final = 0x13

# The nesting the server reads (the root document is depth 1); the corpus's limits.max_depth.
MAX_DEPTH: Final = 100
INT32_MIN: Final = -(2**31)
INT32_MAX: Final = 2**31 - 1
INT64_MIN: Final = -(2**63)
INT64_MAX: Final = 2**63 - 1
# The largest int a float holds exactly, as every smaller one is held.
EXACT_FLOAT: Final = 2**53

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND: Final = timedelta(milliseconds=1)
_HEX_24: Final = re.compile(r"[0-9a-fA-F]{24}")
_HEX_32: Final = re.compile(r"[0-9a-fA-F]{32}")
_UUID_TEXT: Final = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


@dataclass(frozen=True, slots=True)
class DecimalValue:
    """A decimal kept exact as Decimal128."""

    data: bytes


@dataclass(frozen=True, slots=True)
class BinaryValue:
    """Bytes with a binary subtype other than 0 (the default) and 4 (a uuid)."""

    data: bytes
    subtype: int


@dataclass(frozen=True, slots=True)
class UuidValue:
    """A uuid as its 16 bytes: binary subtype 4."""

    data: bytes


@dataclass(frozen=True, slots=True)
class ObjectIdValue:
    """An object id as its 12 bytes."""

    data: bytes


@dataclass(frozen=True, slots=True)
class TimestampValue:
    """A BSON timestamp: seconds and an ordinal, each an unsigned 32-bit number."""

    time: int
    increment: int


@dataclass(frozen=True, slots=True)
class RegexValue:
    """A regular expression as its pattern and flags."""

    pattern: str
    flags: str


def _decimal_bytes(value: Decimal) -> bytes | None:
    try:
        return decimal128.encode(value)
    except decimal128.Decimal128Error:
        return None


def decimal_value(text: str | Decimal) -> DecimalValue:
    """A decimal written as text, kept exact as Decimal128: decimal_value("19.99")."""
    parsed: Decimal | None = None
    if isinstance(text, Decimal):
        parsed = text
    elif isinstance(text, str):  # pyright: ignore[reportUnnecessaryIsInstance]
        try:
            parsed = Decimal(text.strip()) if text.strip() == text else None
        except InvalidOperation:
            parsed = None
    data = None if parsed is None else _decimal_bytes(parsed)
    if data is None:
        raise refuse_request(
            f'{text!r} is not a decimal that Decimal128 holds. Send text such as "19.99" '
            "(at most 34 digits)"
        )
    return DecimalValue(data)


def binary_value(data: bytes, subtype: int = 0) -> BinaryValue:
    """Bytes with a binary subtype (0 unless given; 4 is a uuid, which has its own wrapper)."""
    raw = as_bytes(data)
    if raw is None:
        raise refuse_request("binary_value() takes bytes. Send the bytes")
    whole = as_int(subtype)
    if whole is None or not 0 <= whole <= 255:
        raise refuse_request(f"binary subtype {subtype!r} is not a byte. Send 0 to 255")
    if subtype == 4:
        raise refuse_request("binary subtype 4 is a uuid. Use uuid_value(text) for it")
    return BinaryValue(raw, whole)


def uuid_value(text: str) -> UuidValue:
    """A uuid from its text, with or without hyphens: binary subtype 4."""
    well_formed = isinstance(text, str) and (  # pyright: ignore[reportUnnecessaryIsInstance]
        _UUID_TEXT.fullmatch(text) is not None or _HEX_32.fullmatch(text) is not None
    )
    if not well_formed:
        raise refuse_request(
            f"{text!r} is not a uuid. Send 32 hex digits, hyphenated as 8-4-4-4-12 or not"
        )
    return UuidValue(bytes.fromhex(text.replace("-", "")))


def object_id(hex_text: str) -> ObjectIdValue:
    """An object id from its 24 hex digits."""
    if not isinstance(hex_text, str) or not _HEX_24.fullmatch(hex_text):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise refuse_request(f"{hex_text!r} is not an object id. Send 24 hex digits")
    return ObjectIdValue(bytes.fromhex(hex_text))


def timestamp(time: int, increment: int) -> TimestampValue:
    """A BSON timestamp: seconds and an ordinal, each an unsigned 32-bit number."""
    for what, part in (("time", time), ("increment", increment)):
        whole = as_int(part)
        if whole is None or not 0 <= whole <= 0xFFFFFFFF:
            raise refuse_request(
                f"a timestamp {what} of {part!r} is not an unsigned 32-bit whole number. "
                "Send 0 to 4294967295"
            )
    return TimestampValue(time, increment)


def regex(pattern: str, flags: str = "") -> RegexValue:
    """A regular expression as its pattern and flags; neither may hold a zero byte."""
    for part in (pattern, flags):
        if utf8(part) is None or "\x00" in part:
            raise refuse_request(
                "a regex pattern and its flags are text without a zero byte. "
                "Send them as plain strings"
            )
    return RegexValue(pattern, flags)


def subject(path: str, word: str) -> str:
    """The text a refusal opens with: the field or path and the word it is declared as."""
    return f'field "{path}" is declared {word} and'


def _int32(value: int) -> bytes:
    return bytes([T_INT32]) + struct.pack("<i", value)


def _int64(value: int) -> bytes:
    return bytes([T_INT64]) + struct.pack("<q", value)


def _double(value: float) -> bytes:
    return bytes([T_DOUBLE]) + struct.pack("<d", value)


def _whole(value: int) -> bytes:
    """A whole value as Int32 when it fits, else Int64."""
    return _int32(value) if INT32_MIN <= value <= INT32_MAX else _int64(value)


def _whole_of(value: object, path: str, word: str) -> int:
    """An int in int64 range, or the refusal naming the path."""
    if isinstance(value, int) and not isinstance(value, bool):
        if value < INT64_MIN or value > INT64_MAX:
            raise refuse_request(
                f"{subject(path, word)} {value} does not fit 64 bits. "
                f"Send a value from {INT64_MIN} to {INT64_MAX}"
            )
        return value
    if isinstance(value, float):
        if as_finite_float(value) is None:
            raise refuse_request(
                f"{subject(path, word)} {value} is not a finite number. Send a whole int"
            )
        if not value.is_integer():
            raise refuse_request(
                f"{subject(path, word)} {value} has a fraction. "
                "Send a whole number, or declare the field double"
            )
        raise refuse_request(
            f"{subject(path, word)} {value} is a float. Send an int, as in {int(value)}"
        )
    raise refuse_request(f"{subject(path, word)} {describe(value)} is not a number. Send an int")


def _string(value: object, path: str, word: str) -> bytes:
    raw = utf8(value)
    if raw is None:
        raise refuse_request(
            f"{subject(path, word)} {describe(value)} is not text that is valid UTF-8. "
            "Send a string"
        )
    return bytes([T_STRING]) + struct.pack("<i", len(raw) + 1) + raw + b"\x00"


def _cstring(text: object, path: str) -> bytes:
    raw = utf8(text)
    if raw is None or b"\x00" in raw:
        raise refuse_request(
            f'a member name under "{path}" is not text, holds a zero byte or is not valid UTF-8. '
            "Use plain string member names"
        )
    return raw + b"\x00"


def _element(name: object, typed: bytes, path: str) -> bytes:
    return typed[:1] + _cstring(name, path) + typed[1:]


def _document_of(elements: list[bytes]) -> bytes:
    body = b"".join(elements)
    return struct.pack("<i", 4 + len(body) + 1) + body + b"\x00"


def _enter(path: str, word: str, depth: int) -> None:
    if depth > MAX_DEPTH:
        raise refuse_request(
            f"{subject(path, word)} its value is nested deeper than {MAX_DEPTH} levels, "
            "which hoardDB refuses. Flatten it, or keep the inner part as its own "
            "document or bucket"
        )


def _datetime(value: datetime, path: str, word: str) -> bytes:
    if value.tzinfo is None or value.utcoffset() is None:
        raise refuse_request(
            f"{subject(path, word)} this datetime is naive, which would mean local time on one "
            "machine and UTC on another. Send datetime.now(timezone.utc), or a value with "
            "tzinfo=timezone.utc"
        )
    # floor division: never truncation toward zero
    return bytes([T_DATETIME]) + struct.pack("<q", (value - _EPOCH) // _MILLISECOND)


def _binary_body(data: bytes, subtype: int) -> bytes:
    return struct.pack("<i", len(data)) + bytes([subtype]) + data


def _binary(data: bytes, subtype: int) -> bytes:
    return bytes([T_BINARY]) + _binary_body(data, subtype)


def _decimal(value: Decimal, path: str, word: str) -> bytes:
    data = _decimal_bytes(value)
    if data is None:
        raise refuse_request(
            f"{subject(path, word)} {value} is not a decimal that Decimal128 holds "
            "(at most 34 digits)"
        )
    return bytes([T_DECIMAL]) + data


Wrapper = DecimalValue | BinaryValue | UuidValue | ObjectIdValue | TimestampValue | RegexValue


def _wrapper(value: Wrapper) -> bytes:
    if isinstance(value, DecimalValue):
        return bytes([T_DECIMAL]) + value.data
    if isinstance(value, BinaryValue):
        return _binary(value.data, value.subtype)
    if isinstance(value, UuidValue):
        return _binary(value.data, 4)
    if isinstance(value, ObjectIdValue):
        return bytes([T_OBJECTID]) + value.data
    if isinstance(value, TimestampValue):
        return bytes([T_TIMESTAMP]) + struct.pack("<II", value.increment, value.time)
    return bytes([T_REGEX]) + _cstring(value.pattern, "regex") + _cstring(value.flags, "regex")


_WRAPPERS = (DecimalValue, BinaryValue, UuidValue, ObjectIdValue, TimestampValue, RegexValue)


def _any(value: object, path: str, word: str, depth: int) -> bytes:
    """A value of any BSON form this driver writes, the numbers by the ``number`` rule."""
    if value is None:
        return bytes([T_NULL])
    if isinstance(value, bool):
        return bytes([T_BOOL, 1 if value else 0])
    if isinstance(value, int):
        return _whole(_whole_of(value, path, word))
    if isinstance(value, float):
        if as_finite_float(value) is None:
            raise refuse_request(
                f"{subject(path, word)} {value} is not a finite number. Send a finite number"
            )
        return _double(value)
    if isinstance(value, str):
        return _string(value, path, word)
    raw = as_bytes(value)
    if raw is not None:
        return _binary(raw, 0)
    if isinstance(value, datetime):
        return _datetime(value, path, word)
    if isinstance(value, Decimal):
        return _decimal(value, path, word)
    if isinstance(value, uuid.UUID):
        return _binary(value.bytes, 4)
    if isinstance(value, _WRAPPERS):
        return _wrapper(value)
    items = as_sequence(value)
    if items is not None:
        return _array(items, path, word, depth)
    fields_of = as_mapping(value)
    if fields_of is not None:
        return _object(fields_of, path, word, depth)
    raise refuse_request(
        f"{subject(path, word)} {describe(value)} has no stored form. Send a str, int, float, "
        "bool, None, datetime, bytes, Decimal, UUID, dict or list"
    )


def _object(value: Mapping[Any, Any], path: str, word: str, depth: int) -> bytes:
    _enter(path, word, depth)
    elements: list[bytes] = []
    for name, member in value.items():
        if not isinstance(name, str):
            raise refuse_request(
                f"{subject(path, word)} has the member name {name!r}, which is not a str. "
                "Use string member names"
            )
        elements.append(_element(name, _any(member, f"{path}.{name}", word, depth + 1), path))
    return bytes([T_DOCUMENT]) + _document_of(elements)


def _array(value: Sequence[Any], path: str, word: str, depth: int) -> bytes:
    _enter(path, word, depth)
    elements = [
        _element(str(index), _any(member, f"{path}[{index}]", word, depth + 1), path)
        for index, member in enumerate(value)
    ]
    return bytes([T_ARRAY]) + _document_of(elements)


def _wrapped(value: object, kind: type[Any], name: str, path: str, word: str, how: str) -> bytes:
    if isinstance(value, kind):
        return _wrapper(cast("Wrapper", value))
    raise refuse_request(f"{subject(path, word)} {describe(value)} is not a {name}. Send {how}")


def is_scalar_word(word: str) -> bool:
    """Whether a word is one a document field can be declared with (a scalar word, not a store)."""
    return word in TYPE_WORDS["scalar"]


def typed_value(word: str, value: object, field: str) -> bytes:
    """The typed value of ``value`` for a field declared ``word``: one type byte and the bytes of
    the value. ``field`` names the field in every refusal. A word that is not canonical, a store
    word, or a value the word cannot hold is an InvalidArgumentError, raised before any byte
    is sent.
    """
    if word == "int32":
        whole = as_int(value)
        if whole is not None and INT32_MIN <= whole <= INT32_MAX:
            return _int32(whole)
        if isinstance(value, float):
            _whole_of(value, field, word)  # the fraction or float refusal
        raise refuse_request(
            f"{subject(field, word)} {describe(value)} is not a whole number from {INT32_MIN} to "
            f"{INT32_MAX}. Send one in range, or declare the field int"
        )
    if word == "int":
        return _whole(_whole_of(value, field, word))
    if word == "double":
        real = as_finite_float(value)
        if real is not None:
            return _double(real)
        whole = as_int(value)
        if whole is not None and abs(whole) <= EXACT_FLOAT:
            return _double(float(whole))
        raise refuse_request(
            f"{subject(field, word)} {describe(value)} is not a finite number a double holds "
            "exactly. Send a float"
        )
    if word in ("number", "any"):
        return _any(value, field, word, 1)
    if word == "decimal":
        if isinstance(value, Decimal):
            return _decimal(value, field, word)
        return _wrapped(
            value, DecimalValue, "decimal", field, word, 'decimal_value("19.99") or a Decimal'
        )
    if word == "string":
        return _string(value, field, word)
    if word == "bool":
        if isinstance(value, bool):
            return bytes([T_BOOL, 1 if value else 0])
        raise refuse_request(
            f"{subject(field, word)} {describe(value)} is not a bool. Send True or False"
        )
    if word == "null":
        if value is None:
            return bytes([T_NULL])
        raise refuse_request(f"{subject(field, word)} {describe(value)} is not None. Send None")
    if word == "datetime":
        if isinstance(value, datetime):
            return _datetime(value, field, word)
        raise refuse_request(
            f"{subject(field, word)} {describe(value)} is not a datetime. Send a datetime"
        )
    if word == "binary":
        raw = as_bytes(value)
        if raw is not None:
            return _binary(raw, 0)
        return _wrapped(
            value, BinaryValue, "binary", field, word, "bytes, or binary_value(data, subtype)"
        )
    if word == "uuid":
        if isinstance(value, uuid.UUID):
            return _binary(value.bytes, 4)
        return _wrapped(
            value,
            UuidValue,
            "uuid",
            field,
            word,
            'uuid_value("123e4567-e89b-42d3-a456-426614174000")',
        )
    if word == "objectid":
        return _wrapped(
            value, ObjectIdValue, "objectid", field, word, 'object_id("507f1f77bcf86cd799439011")'
        )
    if word == "bsontimestamp":
        return _wrapped(
            value, TimestampValue, "timestamp", field, word, "timestamp(seconds, ordinal)"
        )
    if word == "regex":
        return _wrapped(value, RegexValue, "regex", field, word, "regex(pattern, flags)")
    if word == "object":
        fields_of = as_mapping(value)
        if fields_of is not None:
            return _object(fields_of, field, word, 1)
        raise refuse_request(f"{subject(field, word)} {describe(value)} is not a dict. Send a dict")
    if word == "array":
        items = as_sequence(value)
        if items is not None:
            return _array(items, field, word, 1)
        raise refuse_request(f"{subject(field, word)} {describe(value)} is not a list. Send a list")
    synonym = TYPE_WORDS["synonyms"].get(word)
    if synonym is not None:
        raise refuse_request(
            f'field "{field}" is declared "{word}", which hoardDB does not use. '
            f'The type word is "{synonym}"'
        )
    if word in TYPE_WORDS["store"]:
        raise refuse_request(
            f'field "{field}" is a {word}, a store and not a scalar. Write to it with the '
            "store's own methods after the document exists"
        )
    raise refuse_request(
        f'field "{field}" is declared "{word}", which is not a type word. '
        f"The words are: {', '.join(TYPE_WORDS['scalar'])}"
    )
