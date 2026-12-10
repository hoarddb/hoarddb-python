# SPDX-License-Identifier: Apache-2.0
"""The keyed codec: the bytes of a RING_KEYED request that a developer's call turns into. Every
request row of ring-inputs.json whose class this driver writes must write its payload_hex, read
back, and write again to the same bytes; every refused row must be refused (the writer from its
intent where a typed call can form it, the reader from the bytes otherwise). The frozen rows are
the reference: nothing here is derived from the Go codec at run time."""

from __future__ import annotations

from typing import Any

import pytest

import ringvec
import vectors
from hoarddb.errors import InvalidArgumentError, ProtocolError
from hoarddb.ring._keyed import (
    RingFieldEntry,
    RingGuardTerm,
    RingKeyedRequest,
    RingRead,
    RingWrite,
    decode_ring_keyed,
    encode_ring_keyed,
)
from hoarddb.ring._options import (
    RingExpandSpec,
    RingReadOptions,
    decode_ring_read_options,
    encode_ring_read_options,
)
from hoarddb.ring._primitives import Prologue
from ringkeyedrows import KEYED_CLASSES_OF_UNIT_3, keyed_request_of, read_of, write_of

INPUTS = ringvec.load_ring_inputs()
KEYED_ROWS = [row for row in INPUTS["rows"] if row["opcode"] == 220]


def class_of(row: dict[str, Any]) -> int:
    body = row["input"].get("write") or row["input"]["read"]
    return int(body["class"])


REPLAYED = [row for row in KEYED_ROWS if class_of(row) in KEYED_CLASSES_OF_UNIT_3]


def test_the_keyed_rows_of_this_unit_are_there_to_be_replayed() -> None:
    assert len(KEYED_ROWS) == 70, "every RING_KEYED row of ring-inputs.json"
    assert len(REPLAYED) == 67, "the rows of the classes 01 to 09, 81 to 84, 87, 88, 89 and 8B"
    for klass in KEYED_CLASSES_OF_UNIT_3:
        assert any(class_of(row) == klass for row in REPLAYED), f"a row for class 0x{klass:x}"


def test_every_keyed_input_row_of_a_written_class_writes_its_payload_hex() -> None:
    for row in REPLAYED:
        assert encode_ring_keyed(keyed_request_of(row["input"])).hex() == row["payload_hex"], row[
            "row"
        ]


def test_every_one_of_those_rows_reads_back_and_writes_again_to_the_same_bytes() -> None:
    for row in REPLAYED:
        read = decode_ring_keyed(bytes.fromhex(row["payload_hex"]))
        assert encode_ring_keyed(read).hex() == row["payload_hex"], row["row"]


def test_a_class_this_driver_does_not_write_yet_is_refused_by_name_and_nothing_is_sent() -> None:
    later = [row for row in KEYED_ROWS if class_of(row) not in KEYED_CLASSES_OF_UNIT_3]
    assert later
    for row in later:
        with pytest.raises(InvalidArgumentError, match="does not write"):
            encode_ring_keyed(keyed_request_of(row["input"]))


def test_a_lease_write_that_carries_the_owners_clock_or_nonce_is_refused_by_the_reader() -> None:
    # The owner stamps the clock (and a claim's nonce); a client sends zeros, and bytes that
    # carry anything else are not a client's request. Offsets are from the end of the payload:
    # a claim ends clock(8) nonce(16), an ack and a release clock(8), an extend clock(8) until(8).
    stamped = {
        "ring lease: claim": (24, 1),
        "ring lease: ack": (8, 1),
        "ring lease: release": (8, 1),
        "ring lease: extend": (16, 9),
    }
    for name, from_end in stamped.items():
        row = next(row for row in KEYED_ROWS if row["row"] == name)
        good = bytes.fromhex(row["payload_hex"])
        for back in from_end:
            bad = bytearray(good)
            bad[len(good) - back] = 1
            with pytest.raises(ProtocolError, match="clock or nonce"):
                decode_ring_keyed(bytes(bad))


REFUSED_KEYED = [
    row
    for row in vectors.driver_vectors()
    if row["group"] == "ring"
    and row["kind"] == "refuse"
    and row["refuse"]["direction"] == "request"
    and row["request"]["opcode"] == 220
]


def test_the_refused_ring_keyed_rows_are_the_eight_of_the_corpus() -> None:
    assert len(REFUSED_KEYED) == 8


def test_every_refused_keyed_row_is_refused_the_writer_from_its_intent_the_reader_from_bytes() -> (
    None
):
    intents = {intent["row"]: intent for intent in INPUTS["intents"]}
    from_intent = 0
    for row in REFUSED_KEYED:
        request = row["request"]
        with pytest.raises(ProtocolError):
            decode_ring_keyed(bytes.fromhex(request["payload_hex"]))
        intent = intents.get(row["name"])
        if intent is None:
            continue
        from_intent += 1
        assert intent["payload_hex"] == request["payload_hex"], (
            f"{row['name']}: the intent is for this row"
        )
        first = intent["refused"]["message"].split(". ")[0].rstrip(".")
        with pytest.raises(InvalidArgumentError) as raised:
            encode_ring_keyed(keyed_request_of(intent["intent"]))
        assert first in raised.value.message, f"{row['name']}: the writer says {first}"
    assert from_intent == 3, "three of the eight are requests a typed call can form"


# ---- the write classes -------------------------------------------------------------------------

HEADER: dict[str, Any] = {
    "bucket_id": 2254663609795936277,
    "decl_version": 1,
    "schema_seen": 1,
    "encoded_id": bytes.fromhex("506164610000"),
}
PROLOGUE = Prologue(epoch=4, state_seq=9, deadline_ms=5000)


def text(value: str) -> bytes:
    """A typed string value: its type byte, then the BSON string."""
    raw = value.encode()
    return b"\x02" + (len(raw) + 1).to_bytes(4, "little") + raw + b"\x00"


def write(klass: int, **members: Any) -> RingKeyedRequest:
    return RingKeyedRequest(
        prologue=PROLOGUE, write=RingWrite(klass=klass, **{**HEADER, **members})
    )


def read(klass: int, **members: Any) -> RingKeyedRequest:
    return RingKeyedRequest(prologue=PROLOGUE, read=RingRead(klass=klass, **{**HEADER, **members}))


def entry(field_id: int, **members: Any) -> RingFieldEntry:
    return RingFieldEntry(field_id=field_id, **members)


def update(**extra: Any) -> RingKeyedRequest:
    return write(2, fields=[entry(2, update_op=1, value=text("x"))], **extra)


def test_an_update_carries_its_trailer_byte_and_a_guard_and_a_return_mode_set_its_bits() -> None:
    plain = encode_ring_keyed(update())
    assert plain[-1] == 0x00, "the trailer of a plain update"
    guarded = encode_ring_keyed(
        update(guard=[RingGuardTerm(field_id=3, value=text("y"))], return_mode=2)
    )
    trailer_at = len(plain) - 1
    assert guarded[trailer_at] == 0x05, "guard bit and return before at bit 1"
    assert guarded[trailer_at + 1] == 1, "one guard term"
    deleted = encode_ring_keyed(write(4, return_mode=2))
    assert deleted[-1] == 0x04


def refuses(request: RingKeyedRequest, pattern: str, label: str) -> None:
    with pytest.raises(InvalidArgumentError, match=pattern):
        encode_ring_keyed(request)
    del label


def test_the_guard_and_return_rules_of_the_wire_are_refused_before_any_byte_is_sent() -> None:
    def terms(*ids: int) -> list[RingGuardTerm]:
        return [RingGuardTerm(field_id=ident, value=text("y")) for ident in ids]

    refuses(update(guard=terms(1)), "ids 0 and 1 are reserved", "field id 1")
    refuses(update(guard=terms(3, 3)), "ascend", "a repeat")
    refuses(update(guard=[RingGuardTerm(field_id=3, value=b"")]), "no value", "an empty term")
    refuses(update(guard=terms(*range(2, 19))), "17 terms", "seventeen terms")
    refuses(update(return_mode=3), "return mode 3", "a return mode of 3")
    refuses(write(4, return_mode=1), "cannot return the document after", "return after on delete")
    refuses(
        write(1, id_value=text("ada"), fields=[], return_mode=1),
        "takes no guard and no return",
        "a return on an insert",
    )
    encode_ring_keyed(update(guard=terms(*range(2, 18))))  # sixteen terms are fine


def test_the_field_rules_of_a_write_are_refused_naming_the_class_and_the_field() -> None:
    value = text("x")
    cases: list[tuple[RingKeyedRequest, str]] = [
        (write(1, fields=[entry(2, value=value)]), "id value"),
        (write(4, id_value=value), "does not carry an id value"),
        (write(1, id_value=text("ada"), fields=[entry(0, value=value)]), "field id 0 is never"),
        (
            write(1, id_value=text("ada"), fields=[entry(2, value=value), entry(2, value=value)]),
            "field id 2 appears twice",
        ),
        (write(1, id_value=text("ada"), fields=[entry(2)]), "field 2 has no value"),
        (write(2, fields=[entry(2, update_op=10, value=value)]), "update code 0x0a"),
        (write(2, fields=[entry(2, update_op=9, value=bytes(3))]), "2-byte field id"),
        (write(4, fields=[entry(2)]), "DELETE carries no fields"),
        (write(5, fields=[]), "exactly one store field"),
        (write(5, fields=[entry(2, verb=8, value=b"")]), "store verb 8"),
        (
            write(1, id_value=text("ada"), fields=[entry(2, update_op=1, value=value)]),
            "does not use an update code",
        ),
        (write(6, fields=[entry(5)], count=0), "claim asks for count 0.*1 to 65535"),
        (write(6, fields=[entry(5)], count=65536), "count 65536.*1 to 65535"),
        (write(6, fields=[]), "exactly one store field"),
        (write(7, fields=[entry(5)]), "16-byte lease id"),
        (write(8, fields=[entry(5)], lease=bytes(15)), "16-byte lease id"),
        (write(9, fields=[entry(5)], lease=bytes(16)), "until"),
        (write(7, fields=[entry(5)], lease=bytes(16), count=1), "does not use a count"),
        (write(6, fields=[entry(5)], count=1, lease=bytes(16)), "does not name a lease"),
        (write(8, fields=[entry(5)], lease=bytes(16), until=5000), "does not use until"),
        (write(6, fields=[entry(5, verb=1)], count=1), "does not use a store verb"),
        (write(0x7F), "neither a write"),
        (write(4, encoded_id=b""), "document id encoding"),
        (write(4, encoded_id=bytes.fromhex("5061646100")), "document id encoding"),
    ]
    for request, pattern in cases:
        refuses(request, pattern, pattern)


def test_a_store_verb_argument_is_one_bson_document_and_a_pop_may_send_none() -> None:
    def verb(code: int, arg: bytes) -> RingKeyedRequest:
        return write(5, fields=[entry(4, verb=code, value=arg)])

    encode_ring_keyed(verb(2, b""))  # a pop with no argument
    refuses(verb(1, b""), "needs a BSON arg", "a push with none")
    refuses(verb(1, bytes([1, 2, 3])), "not a valid BSON document", "not a document")
    refuses(verb(1, bytes(1024 * 1024 + 1)), "at most 1048576 bytes", "over 1 MiB")


# ---- the read classes --------------------------------------------------------------------------


def test_the_read_rules_of_the_wire_are_refused_naming_the_class_and_the_member() -> None:
    cases: list[tuple[RingKeyedRequest, str]] = [
        (read(0x82, field_id=4, limit=0), "asks for count 0 and it must be 1 to 100"),
        (read(0x83, field_id=4, limit=1001), "asks for limit 1001 and it must be 1 to 1000"),
        (read(0x83, field_id=4), "asks for limit"),
        (read(0x84, field_id=4, limit=3), "takes no count or limit"),
        (read(0x81, field_id=4), "names no store field"),
        (read(0x84), "field id 0 is never allocated"),
        (read(0x88, field_id=4), "names the element key"),
        (read(0x88, field_id=4, key="k" * 1025), "1025 bytes"),
        (read(0x88, field_id=4, key="\ud800"), "not valid UTF-8"),
        (read(0x84, field_id=4, key="k"), "names no element key"),
        (read(0x82, field_id=4, limit=1, after=bytes(1)), "takes no cursor"),
        (read(0x83, field_id=4, limit=1, after=bytes(2060)), "at most 2059"),
        (read(0x89, field_names=[]), "fields is empty"),
        (read(0x89, field_names=["A", "A"]), '"A" twice'),
        (read(0x89, field_names=["A"], field_id=4), "names scalar fields"),
        (read(0x81, field_names=["A"]), "names no scalar fields"),
        (read(0x84, field_id=4, options=RingReadOptions(local=True)), "takes no options"),
        (read(0x87, field_id=4), "16-byte lease id"),
        (read(0x87, field_id=4, lease=bytes(16)), "all zeros.*claim first"),
        (read(0x81, lease=bytes.fromhex("5c" * 16)), "names no lease"),
        (
            read(0x87, field_id=4, lease=bytes.fromhex("5c" * 16), limit=1),
            "takes no count or limit",
        ),
        (read(0x81, bucket_id=-1), "outside"),
    ]
    for request, pattern in cases:
        refuses(request, pattern, pattern)


def test_a_store_list_sends_its_cursor_and_a_page_and_a_key_are_written_as_the_wire() -> None:
    page = encode_ring_keyed(read(0x83, field_id=4, limit=2, after=bytes.fromhex("506164610000")))
    assert page.hex()[-24:] == "0004" + "0002" + "0006" + "506164610000"
    keyed = encode_ring_keyed(read(0x88, field_id=4, key="grace"))
    assert keyed.hex()[-18:] == "0004" + "0005" + b"grace".hex()


# ---- the options trailer -----------------------------------------------------------------------


def test_options_that_name_nothing_are_no_trailer_and_an_empty_trailer_has_no_encoding() -> None:
    assert encode_ring_read_options(None) == b""
    assert encode_ring_read_options(RingReadOptions()) == b""
    assert encode_ring_read_options(RingReadOptions(expand=[])) == b""
    with pytest.raises(ProtocolError):
        decode_ring_read_options(bytes.fromhex("0005" + "0500000000"))  # the empty document


def test_the_trailer_is_its_length_and_one_canonical_document_and_it_reads_back() -> None:
    written = encode_ring_read_options(
        RingReadOptions(
            local=True,
            expand=[
                RingExpandSpec(field="Author", fields=["Name"]),
                RingExpandSpec(bucket="User", database="app"),
            ],
        )
    )
    assert int.from_bytes(written[:2], "big") == len(written) - 2
    options, used = decode_ring_read_options(written)
    assert options == RingReadOptions(
        local=True,
        expand=[
            RingExpandSpec(field="Author", fields=["Name"]),
            RingExpandSpec(database="app", bucket="User"),
        ],
    )
    assert used == len(written)


def test_the_trailer_refuses_nine_expansions_a_database_with_no_bucket_and_other_bad_forms() -> (
    None
):
    def refuse(options: RingReadOptions, pattern: str) -> None:
        with pytest.raises(InvalidArgumentError, match=pattern):
            encode_ring_read_options(options)

    refuse(
        RingReadOptions(expand=[RingExpandSpec(field="A") for _ in range(9)]),
        "expand names 9 fields and a call takes at most 8",
    )
    refuse(
        RingReadOptions(expand=[RingExpandSpec(database="app")]),
        'names database "app" and no bucket',
    )
    refuse(
        RingReadOptions(expand=[RingExpandSpec(field="A", fields=[])]),
        r"expand\[0\]\.fields is empty",
    )
    refuse(RingReadOptions(expand=[RingExpandSpec(field="A", fields=["x", "x"])]), "twice")
    refuse(
        RingReadOptions(expand=[RingExpandSpec(field="A", where=bytes([1, 2]))]),
        "filter is not a valid BSON document",
    )
    refuse(
        RingReadOptions(local=True, expand=[RingExpandSpec(field="A", fields=["x" * 256])]),
        "1 to 255",
    )
    refuse(RingReadOptions(expand=[RingExpandSpec(field="A", where=b"")]), "filter|where")


def test_the_trailer_reader_refuses_a_lying_length_one_over_the_cap_and_one_not_canonical() -> None:
    good = encode_ring_read_options(RingReadOptions(local=True))
    for bad in (good[:1], good[:-1], bytes([0x10, 0x01, 0, 0, 0])):
        with pytest.raises(ProtocolError):
            decode_ring_read_options(bad)
    wide = bytearray(good)
    wide[-2] = 0  # local: false written
    with pytest.raises(ProtocolError):
        decode_ring_read_options(bytes(wide))
    assert decode_ring_read_options(b"") == (RingReadOptions(), 0)


def test_a_trailer_on_a_get_a_page_and_get_fields_reads_back_and_rides_after_the_names() -> None:
    reads = [
        read(0x81, options=RingReadOptions(local=True)),
        read(
            0x83,
            field_id=4,
            limit=2,
            options=RingReadOptions(
                expand=[RingExpandSpec(bucket="User", database="app", fields=["Name"])]
            ),
        ),
        read(
            0x89,
            field_names=["Name"],
            options=RingReadOptions(local=True, expand=[RingExpandSpec(field="Author")]),
        ),
    ]
    for request in reads:
        data = encode_ring_keyed(request)
        back = decode_ring_keyed(data)
        assert back.read is not None and request.read is not None
        assert back.read.options == request.read.options
        assert encode_ring_keyed(back) == data


def test_the_reader_refuses_a_request_that_is_not_one_whole_canonical_request() -> None:
    good = encode_ring_keyed(read(0x81))
    for cut, label in ((19, "shorter than the prologue"), (20, "no class byte")):
        with pytest.raises(ProtocolError):
            decode_ring_keyed(good[:cut])
        del label
    with pytest.raises(ProtocolError):
        decode_ring_keyed(good[:-2])  # an id cut short
    prev_end = bytearray(good)
    prev_end[20 + 1 + 24 + 15] = 1
    with pytest.raises(ProtocolError, match="prevEnd"):
        decode_ring_keyed(bytes(prev_end))
    versions = bytearray(good)
    versions[20 + 1 + 8] = 0x80
    with pytest.raises(ProtocolError, match="int64"):
        decode_ring_keyed(bytes(versions))


def test_the_helpers_read_the_same_rows_the_codec_replays() -> None:
    row = KEYED_ROWS[0]
    form = row["input"]
    request = write_of(form["write"]) if "write" in form else read_of(form["read"])
    assert type(request.bucket_id) is int
