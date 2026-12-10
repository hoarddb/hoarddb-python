# SPDX-License-Identifier: Apache-2.0
"""describe_bucket: the request the client writes and the header it reads out of the reply. The
rows of the corpus are the reference: the request writes the payload_hex of "ring admin: describe a
bucket", and the reply row reads as the bucket the corpus says it is. A reply that is not for
describe_bucket, or whose bucket id is not 16 lowercase hex digits, is refused by name. Node's
ring-describe tests, one for one."""

from __future__ import annotations

from typing import Any

import pytest

import vectors
from hoarddb.errors import ProtocolError
from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._describe import (
    RingAggregateInfo,
    decode_describe_bucket,
    encode_describe_bucket,
    is_store_type,
)

ROWS = vectors.driver_vectors()
DESCRIBE_ROW = next(row for row in ROWS if row["name"] == "ring admin: describe a bucket")


def test_the_describe_bucket_request_writes_the_bytes_of_the_corpus_row() -> None:
    assert encode_describe_bucket("app", "User").hex() == DESCRIBE_ROW["request"]["payload_hex"]


def test_the_describe_bucket_reply_row_reads_as_the_header_and_the_field_table_it_states() -> None:
    info = decode_describe_bucket(
        bytes.fromhex(DESCRIBE_ROW["response"]["payload_hex"]), "app", "User"
    )
    assert info.database == "app"
    assert info.name == "User"
    assert info.id == 0x1F4A2C9B7DE30015
    assert info.state == "active"
    assert info.decl_version == 1
    assert info.schema_version_seen == 1
    assert [(field.id, field.name, field.type) for field in info.fields] == [
        (1, "_id_", "any"),
        (2, "Name", "string"),
        (3, "Purchases", "fifoStore"),
    ]
    assert info.aggregates == ()


def test_the_aggregates_of_a_reply_are_read_with_the_store_they_belong_to() -> None:
    payload = write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": "1f4a2c9b7de30016",
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": [
                {"id": 1, "name": "_id_", "type": "any"},
                {"id": 3, "name": "Expenses", "type": "btreeStore"},
            ],
            "aggregates": [
                {"store": "Expenses", "id": 1, "kind": "sum", "field": "Amount", "state": "ready"},
                {
                    "store": "Expenses",
                    "id": 2,
                    "kind": "count by",
                    "by": "Category",
                    "state": "ready",
                },
            ],
        },
    )
    info = decode_describe_bucket(payload, "app", "Order")
    assert info.aggregates == (
        RingAggregateInfo(store="Expenses", id=1, kind="sum", field="Amount", state="ready"),
        RingAggregateInfo(store="Expenses", id=2, kind="count by", by="Category", state="ready"),
    )


def test_a_store_type_is_a_word_ending_in_store_and_id_is_not_one() -> None:
    for word in ("fifoStore", "lifoStore", "hashStore", "btreeStore", "heapStore", "blobStore"):
        assert is_store_type(word) is True, word
    for word in ("string", "int", "any", "Store "):
        assert is_store_type(word) is False, word


def reply_of(**overrides: Any) -> bytes:
    members: dict[str, Any] = {
        "cmd": "describe_bucket",
        "bucket_id": "1f4a2c9b7de30015",
        "state": "active",
        "decl_version": 1,
        "schema_version_seen": 1,
        "fields": [{"id": 1, "name": "_id_", "type": "any"}],
    }
    members.update(overrides)
    return write_canonical("adminBucketReplyDoc", members)


def test_a_reply_for_another_command_is_refused_naming_both() -> None:
    with pytest.raises(ProtocolError, match=r"asked describe_bucket.*alter_bucket"):
        decode_describe_bucket(reply_of(cmd="alter_bucket"), "app", "User")


@pytest.mark.parametrize(
    "bucket_id",
    ["1F4A2C9B7DE30015", "1f4a2c9b7de3001", "1f4a2c9b7de300150", "zzzzzzzzzzzzzzzz", ""],
)
def test_a_bucket_id_that_is_not_16_lowercase_hex_digits_is_refused(bucket_id: str) -> None:
    with pytest.raises(ProtocolError):
        decode_describe_bucket(reply_of(bucket_id=bucket_id), "app", "User")


def test_a_state_that_is_neither_active_nor_dropping_is_refused() -> None:
    with pytest.raises(ProtocolError, match="state"):
        decode_describe_bucket(reply_of(state="gone"), "app", "User")


def test_a_reply_cut_short_is_refused() -> None:
    payload = bytes.fromhex(DESCRIBE_ROW["response"]["payload_hex"])
    with pytest.raises(ProtocolError):
        decode_describe_bucket(payload[:-3], "app", "User")
