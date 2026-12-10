# SPDX-License-Identifier: Apache-2.0
"""Value classes: what a declared type word writes for a Python value. The server stores the
sender's width, so no vector checks the choice; these tests read the type byte back from the bytes
the driver wrote, and pin the bytes of every word. The layout is the Go driver's outcome: one type
byte, then the bytes of the BSON value.

Python has one int and one float, so three of Node's rules change shape: a float is always a
Double (there is no as-double wrapper), an int is Int32 when it fits and Int64 otherwise, and the
Node 2^53 refusal is the int64 range check.
"""

from __future__ import annotations

import uuid as uuidlib
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from hoarddb.errors import InvalidArgumentError
from hoarddb.ring._values import (
    binary_value,
    decimal_value,
    is_scalar_word,
    object_id,
    regex,
    timestamp,
    typed_value,
    uuid_value,
)

TYPE = {
    "double": 0x01,
    "string": 0x02,
    "document": 0x03,
    "array": 0x04,
    "binary": 0x05,
    "objectid": 0x07,
    "bool": 0x08,
    "datetime": 0x09,
    "null": 0x0A,
    "regex": 0x0B,
    "int32": 0x10,
    "timestamp": 0x11,
    "int64": 0x12,
    "decimal": 0x13,
}

OBJECT_ID = "507f1f77bcf86cd799439011"
UUID_TEXT = "123e4567-e89b-42d3-a456-426614174000"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ONE_POINT_FIVE = "0f000000000000000000000000003e30"

# declared word, value, the type byte it must write, the typed value in hex ("" = type only)
WORDS: list[tuple[str, Any, int, str]] = [
    ("int32", 5, TYPE["int32"], "1005000000"),
    ("int32", -2147483648, TYPE["int32"], "1000000080"),
    ("int", 5, TYPE["int32"], "1005000000"),
    ("int", 2147483647, TYPE["int32"], "10ffffff7f"),
    ("int", 2147483648, TYPE["int64"], "120000008000000000"),
    ("int", 3000000000, TYPE["int64"], "12005ed0b200000000"),
    ("int", -3000000000, TYPE["int64"], "1200a22f4dffffffff"),
    ("int", 2**40, TYPE["int64"], "120000000000010000"),
    ("int", 2**60, TYPE["int64"], "120000000000000010"),
    ("double", 5, TYPE["double"], "010000000000001440"),
    ("double", 1.5, TYPE["double"], "01000000000000f83f"),
    ("number", 5, TYPE["int32"], "1005000000"),
    ("number", 3000000000, TYPE["int64"], "12005ed0b200000000"),
    ("number", 1.5, TYPE["double"], "01000000000000f83f"),
    ("number", 5.0, TYPE["double"], "010000000000001440"),
    ("number", 9007199254740993, TYPE["int64"], "120100000000002000"),
    ("number", decimal_value("1.5"), TYPE["decimal"], "13" + ONE_POINT_FIVE),
    ("number", Decimal("1.5"), TYPE["decimal"], "13" + ONE_POINT_FIVE),
    ("decimal", decimal_value("1.5"), TYPE["decimal"], "13" + ONE_POINT_FIVE),
    ("decimal", Decimal("1.5"), TYPE["decimal"], "13" + ONE_POINT_FIVE),
    ("string", "Ada", TYPE["string"], "020400000041646100"),
    ("string", "", TYPE["string"], "020100000000"),
    ("bool", True, TYPE["bool"], "0801"),
    ("bool", False, TYPE["bool"], "0800"),
    ("null", None, TYPE["null"], "0a"),
    ("datetime", EPOCH, TYPE["datetime"], "090000000000000000"),
    ("datetime", datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC), TYPE["datetime"], "09e803000000000000"),
    (
        "datetime",
        datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
        TYPE["datetime"],
        "09ffffffffffffffff",
    ),
    ("binary", bytes([1, 2]), TYPE["binary"], "0502000000000102"),
    ("binary", bytearray([1, 2]), TYPE["binary"], "0502000000000102"),
    ("binary", binary_value(bytes([9]), 0x80), TYPE["binary"], "05010000008009"),
    ("uuid", uuid_value(UUID_TEXT), TYPE["binary"], "051000000004123e4567e89b42d3a456426614174000"),
    (
        "uuid",
        uuidlib.UUID(UUID_TEXT),
        TYPE["binary"],
        "051000000004123e4567e89b42d3a456426614174000",
    ),
    ("objectid", object_id(OBJECT_ID), TYPE["objectid"], "07" + OBJECT_ID),
    ("bsontimestamp", timestamp(1, 2), TYPE["timestamp"], "110200000001000000"),
    ("regex", regex("a", "i"), TYPE["regex"], "0b61006900"),
    ("object", {"a": 1}, TYPE["document"], "030c0000001061000100000000"),
    (
        "array",
        [1, "x"],
        TYPE["array"],
        "04150000001030000100000002310002000000780000",
    ),
    ("array", (1, "x"), TYPE["array"], ""),
    ("any", "Ada", TYPE["string"], "020400000041646100"),
    ("any", 2.5, TYPE["double"], "010000000000000440"),
    ("any", True, TYPE["bool"], "0801"),
    ("any", None, TYPE["null"], "0a"),
    ("any", {"a": 1.5, "big": 3000000000, "n": None, "ok": True}, TYPE["document"], ""),
]


def refusal(word: str, value: Any, field: str) -> InvalidArgumentError:
    with pytest.raises(InvalidArgumentError) as raised:
        typed_value(word, value, field)
    return raised.value


def test_each_declared_word_writes_the_wire_type_of_the_design_table() -> None:
    for word, value, wire_type, hex_text in WORDS:
        written = typed_value(word, value, "Field")
        # the type byte, read back from its own bytes
        assert written[0] == wire_type, f"{word} of {value!r}"
        if hex_text:
            assert written.hex() == hex_text, f"{word} of {value!r}"


def test_3000000000_for_an_int_field_is_written_as_int64() -> None:
    written = typed_value("int", 3000000000, "Age")
    assert written[0] == TYPE["int64"]
    assert written.hex() == "12005ed0b200000000"


def test_a_whole_number_that_fits_int32_is_written_as_int32_for_an_int_field() -> None:
    assert typed_value("int", 41, "Age")[0] == TYPE["int32"]


@pytest.mark.parametrize("word", ["int", "int32"])
def test_a_fraction_for_an_int_field_is_refused_naming_the_field(word: str) -> None:
    error = refusal(word, 1.5, "Age")
    assert '"Age"' in error.message
    assert "1.5" in error.message
    assert "whole number" in error.message


@pytest.mark.parametrize("word", ["int", "int32"])
def test_a_float_with_no_fraction_is_still_a_float_and_the_message_says_to_send_an_int(
    word: str,
) -> None:
    error = refusal(word, 5.0, "Age")
    assert '"Age"' in error.message
    assert "float" in error.message


def test_an_int_past_what_int64_holds_is_refused_naming_the_field_and_the_range() -> None:
    for word in ("int", "number", "any"):
        error = refusal(word, 2**63, "Big")
        assert '"Big"' in error.message, word
        assert "64 bits" in error.message, word
    assert '"Big"' in refusal("int", -(2**63) - 1, "Big").message
    assert typed_value("int", -(2**63), "Big")[0] == TYPE["int64"]
    assert typed_value("int", 2**63 - 1, "Big")[0] == TYPE["int64"]


def test_a_float_past_what_an_int_holds_is_a_double_for_number_and_any() -> None:
    assert typed_value("number", 2.0**60, "Big")[0] == TYPE["double"]
    assert typed_value("any", 2.0**60, "Big")[0] == TYPE["double"]


def test_int32_takes_only_a_whole_number_in_range() -> None:
    error = refusal("int32", 3000000000, "Age")
    assert '"Age"' in error.message
    assert "int32" in error.message
    refusal("int32", -2147483649, "Age")
    refusal("int32", True, "Age")


def test_double_takes_a_finite_number_and_always_writes_a_double() -> None:
    assert typed_value("double", 3, "Price")[0] == TYPE["double"]
    for bad in (float("nan"), float("inf"), "1", None, True, 2**53 + 1):
        assert '"Price"' in refusal("double", bad, "Price").message, repr(bad)
    for bad in (float("nan"), float("-inf")):
        assert '"Price"' in refusal("number", bad, "Price").message


@pytest.mark.parametrize(
    ("word", "value"),
    [
        ("string", 5),
        ("string", b"x"),
        ("string", "a\ud800"),
        ("bool", 1),
        ("null", 0),
        ("datetime", "now"),
        ("datetime", datetime(2026, 1, 1)),
        ("binary", "abc"),
        ("uuid", "not-a-uuid"),
        ("objectid", "xyz"),
        ("decimal", 1.5),
        ("object", [1]),
        ("object", "x"),
        ("array", {"a": 1}),
        ("regex", "a"),
        ("bsontimestamp", 5),
    ],
)
def test_a_value_that_is_not_of_the_declared_word_is_refused_naming_the_field(
    word: str, value: Any
) -> None:
    assert '"Thing"' in refusal(word, value, "Thing").message


def test_the_aware_extremes_of_datetime_are_written() -> None:
    # datetime stops at years 1 and 9999, inside int64 milliseconds: only a naive one is refused.
    assert typed_value("datetime", datetime.max.replace(tzinfo=UTC), "When")[0] == TYPE["datetime"]
    assert typed_value("datetime", datetime.min.replace(tzinfo=UTC), "When")[0] == TYPE["datetime"]


def test_the_wrappers_refuse_what_cannot_be_written() -> None:
    bad: list[Any] = [
        lambda: decimal_value("not a number"),
        lambda: decimal_value(Decimal("1" * 35)),
        lambda: decimal_value(1.5),  # type: ignore[arg-type]
        lambda: object_id("12"),
        lambda: uuid_value("123"),
        lambda: binary_value(bytes([1]), 256),
        lambda: binary_value(bytes([1]), 4),
        lambda: binary_value("a"),  # type: ignore[arg-type]
        lambda: timestamp(2**32, 0),
        lambda: timestamp(0, -1),
        lambda: regex("a\x00", ""),
        lambda: regex("a", "i\x00"),
    ]
    for make in bad:
        with pytest.raises(InvalidArgumentError):
            make()


def test_a_uuid_may_be_written_with_or_without_its_hyphens() -> None:
    plain = typed_value("uuid", uuid_value(UUID_TEXT.replace("-", "")), "Id")
    assert plain == typed_value("uuid", uuid_value(UUID_TEXT), "Id")


def test_numbers_inside_an_object_or_an_array_follow_the_number_rule_wherever_they_sit() -> None:
    written = typed_value(
        "object",
        {
            "small": 1,
            "big": 3000000000,
            "half": 1.5,
            "fixed": 2.0,
            "exact": 5,
            "list": [1, 2.5],
            "when": EPOCH,
            "ref": uuidlib.UUID(UUID_TEXT),
            "dec": Decimal("1.5"),
        },
        "Meta",
    )
    hex_text = written.hex()
    assert written[0] == TYPE["document"]
    assert "10736d616c6c0001000000" in hex_text, "small is int32"
    assert "1262696700005ed0b200000000" in hex_text, "big is int64"
    assert "0168616c6600000000000000f83f" in hex_text, "half is a double"
    assert "016669786564000000000000000040" in hex_text, "a float with no fraction is a double"
    assert "1065786163740005000000" in hex_text, "an int that fits is int32"
    assert "05726566001000000004" in hex_text, "a UUID is binary subtype 4"
    assert "1364656300" + ONE_POINT_FIVE in hex_text, "a Decimal is decimal128"
    for path, value in (
        ("Meta.deep.n", {"deep": {"n": 2**63}}),
        ("Meta.fn", {"fn": lambda: 1}),
        ("Meta.m", {"m": {1, 2}}),
        ("Meta.list[1]", {"list": [1, object()]}),
    ):
        assert f'"{path}"' in refusal("object", value, "Meta").message, path


def test_an_object_key_that_is_not_text_is_refused() -> None:
    assert '"Meta"' in refusal("object", {1: 2}, "Meta").message


def test_a_value_nested_past_100_levels_is_refused() -> None:
    nested: dict[str, Any] = {}
    for _ in range(1, 99):
        nested = {"a": nested}
    typed_value("object", nested, "Deep")
    assert (
        "nested deeper than 100 levels" in refusal("object", {"a": {"a": nested}}, "Deep").message
    )
    loop: dict[str, Any] = {}
    loop["self"] = loop
    assert "nested deeper than 100 levels" in refusal("any", loop, "Deep").message


def test_a_word_that_is_not_canonical_is_refused_with_the_word_to_use() -> None:
    error = refusal("integer", 5, "Age")
    assert '"integer"' in error.message
    assert '"int"' in error.message
    assert '"bool"' in refusal("boolean", True, "Ok").message
    assert '"double"' in refusal("float", 1, "Ok").message
    assert '"int"' in refusal("int64", 1, "Ok").message
    assert '"datetime"' in refusal("date", EPOCH, "Ok").message
    assert '"datetime"' in refusal("timestamp", 1, "Ok").message
    store = refusal("fifoStore", 1, "Purchases").message
    assert '"Purchases"' in store
    assert "store" in store
    assert '"widget"' in refusal("widget", 1, "Thing").message


def test_every_scalar_word_is_a_scalar_word_and_a_store_word_is_not() -> None:
    assert is_scalar_word("int")
    assert is_scalar_word("bsontimestamp")
    assert not is_scalar_word("fifoStore")
    assert not is_scalar_word("integer")
