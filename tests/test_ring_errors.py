# SPDX-License-Identifier: Apache-2.0
"""The error decoder and the error classes: every ERROR frame of the corpus that answers a list, a
count or a keyed request decodes to its code, its detail and its write_outcome; the four refused
frames are refused; every registered code has a class and a row; and what a frame is allowed to
say about a write is read only where the wire says it.

Python's mapping onto the driver's hierarchy: a ring refusal is a RingError, which is a
HoardDBError; the codes the driver already has a class for (not found, permission denied, invalid
argument, unavailable, field type, conflict, document exists) are also an instance of that class,
so ``except NotFoundError`` catches the ring's NOT_FOUND."""

from __future__ import annotations

import pytest

import ejson
import rawbson
import vectors
from hoarddb.errors import (
    ConflictError,
    DocumentExistsError,
    FieldTypeError,
    HoardDBError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProtocolError,
    UnavailableError,
)
from hoarddb.ring._constants import CODES
from hoarddb.ring._error_frame import (
    RingErrorDetail,
    RingErrorFrame,
    decode_ring_error_frame,
    display_text,
    ring_code_name,
)
from hoarddb.ring._errors import (
    REGISTERED_RING_CODES,
    RING_CLASS_CODES,
    RING_ERROR_CLASS,
    DocumentExistsRingError,
    NotOwnerError,
    RingError,
    SchemaNotCurrentError,
    UserExistsError,
    is_expired,
    is_ring_not_found,
    ring_error_from_frame,
    ring_error_of,
)
from hoarddb.ring._outcome import write_outcome_of

VECTORS = vectors.driver_vectors()
ERROR_ROWS = [
    row
    for row in VECTORS
    if row["group"] == "ring"
    and row["kind"] == "exchange"
    and row["response"]["opcode"] == 162
    and row["request"]["opcode"] in (218, 219, 220)
]
WRITE_CLASS_BYTE_AT = 20


def is_write(row: dict[str, object]) -> bool:
    request: dict[str, object] = row["request"]  # type: ignore[assignment]
    if request["opcode"] != 220:
        return False
    return 1 <= bytes.fromhex(str(request["payload_hex"]))[WRITE_CLASS_BYTE_AT] <= 9


def payload_of(row: dict[str, object]) -> bytes:
    response: dict[str, object] = row["response"]  # type: ignore[assignment]
    return bytes.fromhex(str(response["payload_hex"]))


def has_write_outcome(row: dict[str, object]) -> bool:
    expected = row.get("error")
    return isinstance(expected, dict) and "write_outcome" in expected


WRITE_OUTCOME_ROWS = [row for row in VECTORS if has_write_outcome(row)]


def is_create(row: dict[str, object]) -> bool:
    """Whether the row answers a create, the only admin command the driver reads the member
    for: alter and drop are sent once and their word is not read."""
    request: dict[str, object] = row["request"]  # type: ignore[assignment]
    if request["opcode"] != 221:
        return False
    payload: dict[str, object] = request["payload_json"]  # type: ignore[assignment]
    return payload["cmd"] in ("create_database", "create_bucket")


def test_the_error_rows_of_lists_counts_and_keyed_requests_are_there_to_be_replayed() -> None:
    assert len(ERROR_ROWS) == 28


def test_every_error_row_decodes_to_its_code_its_detail_its_text_and_its_write_outcome() -> None:
    for row in ERROR_ROWS:
        frame = decode_ring_error_frame(payload_of(row))
        expected = row["error"]
        assert frame.code == expected["code"], row["name"]
        assert ring_code_name(frame.code) == expected["name"], row["name"]
        for word in expected.get("message_contains", []):
            assert word in frame.message, f"{row['name']}: the message names {word}"
        assert frame.write_outcome == expected.get("write_outcome"), f"{row['name']}: write_outcome"
        wire = row["response"]["payload_json"].get("detail")
        if wire is None:
            assert frame.detail is None, f"{row['name']}: no detail"
        else:
            assert frame.detail is not None, f"{row['name']}: detail"
            assert frame.detail.members() == ejson.to_python(wire), f"{row['name']}: detail"


def test_an_error_row_becomes_the_class_of_its_code_with_the_word_where_the_wire_says() -> None:
    for row in ERROR_ROWS:
        expected = row["error"]
        as_write = ring_error_from_frame(payload_of(row), operation="insert", write=is_write(row))
        assert isinstance(as_write, RingError) and isinstance(as_write, HoardDBError), row["name"]
        assert as_write.code == expected["name"], row["name"]
        assert as_write.ring_code == expected["code"], row["name"]
        assert as_write.wire_code == expected["code"], row["name"]
        word = (
            expected.get("write_outcome")
            if is_write(row) and expected["name"] == "UNAVAILABLE"
            else None
        )
        assert as_write.write_outcome == word, f"{row['name']}: the word of a keyed write"
        as_read = ring_error_from_frame(payload_of(row), operation="get")
        assert as_read.write_outcome is None, f"{row['name']}: a read never carries a word"


def test_every_write_outcome_row_reaches_the_public_error_where_go_reads_it() -> None:
    """The corpus has seven rows with the member: three words on UNAVAILABLE, the member on
    another code, and the three create_bucket answers. The decoder keeps the word of every row;
    the refusal a caller sees carries it only on an UNAVAILABLE that answers a keyed write, a
    batch operation or a create, as the Go driver does."""
    assert len(WRITE_OUTCOME_ROWS) == 7
    for row in WRITE_OUTCOME_ROWS:
        expected: dict[str, object] = row["error"]
        frame = decode_ring_error_frame(payload_of(row))
        assert frame.write_outcome == expected["write_outcome"], row["name"]
        reads_word = is_write(row) or is_create(row)
        refusal = ring_error_from_frame(payload_of(row), operation="insert", write=reads_word)
        public = (
            expected["write_outcome"] if reads_word and expected["name"] == "UNAVAILABLE" else None
        )
        assert refusal.write_outcome == public, f"{row['name']}: the public write_outcome"


def test_a_frame_without_write_outcome_decodes_as_go_does() -> None:
    """The decoder invents no word: an older node's frame is not stated, never not_applied.
    The write layer declares it unknown, which the admin tests hold."""
    payload = frame_of(code_member(), rawbson.string_element("message", "try again"))
    assert decode_ring_error_frame(payload).write_outcome is None
    refusal = ring_error_from_frame(payload, operation="insert", write=True)
    assert refusal.write_outcome is None


REFUSED_ERRORS = [
    row
    for row in VECTORS
    if row["group"] == "ring" and row["kind"] == "refuse" and row["refuse"]["direction"] == "error"
]


def test_the_refused_error_frames_are_the_four_of_the_corpus_and_each_is_refused() -> None:
    assert len(REFUSED_ERRORS) == 4
    for row in REFUSED_ERRORS:
        with pytest.raises(ProtocolError):
            decode_ring_error_frame(payload_of(row))


def code_member(value: int = 6) -> bytes:
    return rawbson.element(0x10, "code", rawbson.int32(value))


def frame_of(*members: bytes) -> bytes:
    return rawbson.document(*members)


def test_a_write_outcome_that_is_empty_unlisted_not_a_string_or_not_last_is_refused() -> None:
    base = [code_member(), rawbson.string_element("message", "try again")]
    string = rawbson.string_element
    cases: list[tuple[list[bytes], str]] = [
        ([string("write_outcome", "")], 'write_outcome ""'),
        (
            [string("write_outcome", "applied_degraded")],
            '"applied_degraded" is not one of not_applied, applied or unknown',
        ),
        (
            [rawbson.element(0x10, "write_outcome", rawbson.int32(1))],
            "write_outcome is not a string",
        ),
        ([string("write_outcome", "applied"), string("extra", "x")], "must be the last member"),
    ]
    for members, pattern in cases:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_error_frame(frame_of(*base, *members))
    applied = decode_ring_error_frame(frame_of(*base, string("write_outcome", "applied")))
    assert applied.write_outcome == "applied"
    assert decode_ring_error_frame(frame_of(*base)).write_outcome is None, (
        "absent is never not_applied"
    )


def test_the_frame_is_refused_when_it_is_not_the_layout() -> None:
    code = code_member()
    message = rawbson.string_element("message", "try again")
    string = rawbson.string_element
    cases: list[tuple[bytes, str]] = [
        (frame_of(message, code), "out of order"),
        (frame_of(code, message, message), '"message" twice'),
        (frame_of(rawbson.element(0x12, "code", bytes(8)), message), "not an int32"),
        (frame_of(code, string("message", "")), "needs a message"),
        (frame_of(code), "needs a code and a message"),
        (frame_of(code_member(-1), message), "outside 0 to 65535"),
        (frame_of(code_member(70000), message), "outside 0 to 65535"),
        (frame_of(code, string("message", "x" * 65537)), "at most 65536"),
        (
            frame_of(
                code, message, rawbson.element(0x03, "detail", rawbson.document(string("a", "b")))
            ),
            "UNAVAILABLE has no detail shape",
        ),
        (
            frame_of(
                code_member(1),
                message,
                rawbson.element(
                    0x03, "detail", rawbson.document(rawbson.element(0x08, "expired", b"\x00"))
                ),
            ),
            "expired: false",
        ),
    ]
    for payload, pattern in cases:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_error_frame(payload)


def test_a_code_this_driver_does_not_list_keeps_its_number_and_text_and_drops_its_detail() -> None:
    text = 'create user "ada" was not applied'
    detail = rawbson.element(
        0x03, "detail", rawbson.document(rawbson.string_element("node", "node-a"))
    )
    frame = decode_ring_error_frame(
        frame_of(code_member(0x7F31), rawbson.string_element("message", text), detail)
    )
    assert frame == RingErrorFrame(code=0x7F31, message=text)
    error = ring_error_of(message=frame.message, ring_code=frame.code, operation="insert")
    assert error.code == "UNKNOWN(32561)"
    assert error.error_class is None


def test_a_member_the_reader_does_not_know_is_skipped_in_any_place_before_write_outcome() -> None:
    string = rawbson.string_element
    frame = decode_ring_error_frame(
        frame_of(
            code_member(),
            string("future", "x"),
            string("message", "try again"),
            string("write_outcome", "unknown"),
        )
    )
    assert frame == RingErrorFrame(code=6, message="try again", write_outcome="unknown")


def test_a_detail_is_held_to_the_rules_of_its_code() -> None:
    string = rawbson.string_element

    def owner(members: list[bytes]) -> bytes:
        return frame_of(
            code_member(19),
            string("message", "wrong node"),
            rawbson.element(0x03, "detail", rawbson.document(*members)),
        )

    epoch = rawbson.element(0x12, "epoch", bytes(8))

    def slot(value: int) -> bytes:
        return rawbson.element(0x10, "slot", rawbson.int32(value))

    good = [string("owner", "node-b"), string("owner_addr", "b:1"), epoch, slot(5)]
    assert decode_ring_error_frame(owner(good)).detail == RingErrorDetail(
        owner="node-b", owner_addr="b:1", epoch=0, slot=5
    )
    cases: list[tuple[list[bytes], str]] = [
        ([string("owner", ""), *good[1:]], "name the node"),
        ([*good[:3], slot(8192)], "slot 8192"),
        ([*good[:3], slot(-1)], "slot -1"),
        ([good[0], good[1], good[3], epoch], "epoch|order"),
    ]
    for members, pattern in cases:
        with pytest.raises(ProtocolError, match=pattern):
            decode_ring_error_frame(owner(members))
    quorum = frame_of(
        code_member(22),
        string("message", "no majority"),
        rawbson.element(
            0x03,
            "detail",
            rawbson.document(
                rawbson.element(0x10, "voters", rawbson.int32(3)),
                rawbson.element(0x10, "answered", rawbson.int32(-1)),
            ),
        ),
    )
    with pytest.raises(ProtocolError, match="answered is -1"):
        decode_ring_error_frame(quorum)


DISPLAY_CASES: list[tuple[str, bytes, str]] = [
    ("a newline", b"two\nlines", "two\nlines"),
    ("a tab", b"a\tb", "a\tb"),
    ("an ESC", b"bad\x1b[31m red", "bad\\x1b[31m red"),
    ("a BEL", b"ring\x07", "ring\\x07"),
    ("a byte 0xff", b"bad \xff byte", "bad \\xff byte"),
    ("a split rune", b"cut \xe2\x82", "cut \\xe2\\x82"),
    ("a C1 control", f"nel{chr(0x85)}".encode(), "nel\\x85"),
    ("a right-to-left override", f"file {chr(0x202E)}exe.txt".encode(), "file \\u202eexe.txt"),
    ("a line separator", f"one{chr(0x2028)}two".encode(), "one\\u2028two"),
    ("a paragraph separator", f"one{chr(0x2029)}two".encode(), "one\\u2029two"),
    ("a zero-width space", f"na{chr(0x200B)}me".encode(), "na\\u200bme"),
    ("a byte order mark", f"{chr(0xFEFF)}text".encode(), "\\ufefftext"),
    ("a soft hyphen", f"so{chr(0xAD)}ft".encode(), "so\\u00adft"),
    ("a tag character", f"tag{chr(0xE0001)}".encode(), "tag\\U000e0001"),
    ("an overlong NUL", b"\xc0\x80", "\\xc0\\x80"),
    ("clean text", b"nothing to do", "nothing to do"),
    ("valid multi-byte", "caf\u00e9 \u20ac".encode(), "caf\u00e9 \u20ac"),
]


@pytest.mark.parametrize(("name", "raw", "shown"), DISPLAY_CASES, ids=[c[0] for c in DISPLAY_CASES])
def test_a_message_is_made_safe_to_print_and_never_refused_for_its_text(
    name: str, raw: bytes, shown: str
) -> None:
    assert display_text(raw) == shown, name
    text = rawbson.element(0x02, "message", rawbson.int32(len(raw) + 1) + raw + b"\x00")
    assert decode_ring_error_frame(frame_of(code_member(), text)).message == shown


# ---- the classes -------------------------------------------------------------------------------


def test_every_registered_code_has_a_class_and_every_code_from_0x12_a_class_of_its_own() -> None:
    assert sorted(REGISTERED_RING_CODES) == sorted(RING_ERROR_CLASS), "the table holds the registry"
    for code in (entry for entry in CODES if entry["value"] >= 0x12):
        error = ring_error_of(message="m", ring_code=code["value"], operation="op")
        assert error.code == code["name"]
        assert error.ring_code == code["value"]
        assert error.error_class is not None, f"{code['name']} has a class"
        assert type(error) is not RingError, f"{code['name']} has a class of its own"
    assert type(ring_error_of(message="m", ring_code=0x12, operation="op")).__name__ == (
        "DocumentExistsRingError"
    )
    assert isinstance(
        ring_error_of(message="m", ring_code=0x12, operation="op"), DocumentExistsRingError
    )
    assert isinstance(ring_error_of(message="m", ring_code=19, operation="op"), NotOwnerError)
    assert isinstance(
        ring_error_of(message="m", ring_code=32, operation="op"), SchemaNotCurrentError
    )
    assert isinstance(ring_error_of(message="m", ring_code=43, operation="op"), UserExistsError)
    assert len(RING_CLASS_CODES) == 26, "the codes 0x13 to 0x2C"


def test_a_ring_refusal_is_also_the_class_of_the_same_name_in_the_drivers_hierarchy() -> None:
    expected: dict[int, type[HoardDBError]] = {
        1: NotFoundError,
        3: PermissionDeniedError,
        4: InvalidArgumentError,
        6: UnavailableError,
        16: FieldTypeError,
        18: DocumentExistsError,
        29: ConflictError,
    }
    for number, parent in expected.items():
        error = ring_error_of(message="m", ring_code=number, operation="op")
        assert isinstance(error, RingError) and isinstance(error, parent), number
    too_large = ring_error_of(message="m", ring_code=14, operation="op")
    assert type(too_large) is RingError and too_large.code == "RESULT_TOO_LARGE"


def test_a_ring_error_pickles_with_its_ring_code_and_detail() -> None:
    import pickle

    error = ring_error_of(
        message="m",
        ring_code=19,
        operation="get",
        detail=RingErrorDetail(owner="node-b", epoch=3),
        request_id="abc",
    )
    again = pickle.loads(pickle.dumps(error))
    assert isinstance(again, NotOwnerError)
    assert again.ring_code == 19 and again.detail == RingErrorDetail(owner="node-b", epoch=3)


def test_every_ring_code_of_the_registry_has_a_row_in_the_corpus() -> None:
    row_codes = {
        row["error"]["code"]
        for row in VECTORS
        if row["group"] == "ring" and row["kind"] == "exchange" and "error" in row
    }
    missing = [
        entry["name"] for entry in CODES if entry["ring"] and entry["value"] not in row_codes
    ]
    assert missing == [], "a ring code with no frozen row: add one to the vectors"


def test_the_helpers_read_the_detail_and_the_word_never_the_message() -> None:
    expired = ring_error_of(
        message="gone", ring_code=1, operation="get", detail=RingErrorDetail(expired=True)
    )
    assert is_expired(expired) is True
    assert is_ring_not_found(expired) is True
    assert (
        is_expired(ring_error_of(message="document expired", ring_code=1, operation="get")) is False
    )
    assert is_expired(Exception("x")) is False
    unknown = ring_error_of(message="m", ring_code=6, operation="insert", write_outcome="unknown")
    assert write_outcome_of(unknown) == "unknown"
    plain = ring_error_of(message="m", ring_code=6, operation="insert")
    assert write_outcome_of(plain) is None, "no word is not not_applied"
    assert write_outcome_of(Exception("x")) is None
