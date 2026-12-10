# SPDX-License-Identifier: Apache-2.0
"""Held: replays the payloads of the legacy wire's exchange rows, which clients/testdata no longer
holds. Split out of tests/test_bson.py; see README.md here."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import bsonvec
from hoarddb import Opaque
from hoarddb._bson import deserialize, serialize

# --- the driver vectors' own payloads, and the independent test-only reader ----------------------


def _payloads() -> list[tuple[str, bytes]]:
    import vectors

    out: list[tuple[str, bytes]] = []
    for vec in vectors.driver_vectors(kind="exchange"):
        for side in ("request", "response"):
            part = vec[side]
            raw = part.get("payload_hex")
            if not raw or part["opcode_name"] in ("GET_FAST", "GET_FAST_RESPONSE"):
                continue
            if "payload_json" not in part:
                continue  # raw bytes on purpose (testing.md)
            out.append((f"{vec['name']} ({side})", bytes.fromhex(raw)))
    return out


def _plain(value: Any) -> Any:
    """Reduce the codec's richer values to what the test-only reader can produce."""
    if isinstance(value, datetime):
        return int((value - bsonvec.EPOCH) // timedelta(milliseconds=1))
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}  # pyright: ignore[reportUnknownVariableType]
    if isinstance(value, list):
        return [_plain(v) for v in value]  # pyright: ignore[reportUnknownVariableType]
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, Decimal):
        return value.as_tuple()
    return value


def test_every_payload_in_the_driver_vectors_decodes_and_agrees_with_the_test_reader() -> None:
    import minibson

    payloads = _payloads()
    assert len(payloads) > 300
    compared = 0
    for name, raw in payloads:
        decoded = deserialize(raw)  # must not raise: these are the server's own bytes
        assert serialize(deserialize(serialize(decoded))) == serialize(decoded), name
        try:
            reference = minibson.loads(raw)
        except AssertionError:
            continue  # a type the small reference reader does not know
        if any(isinstance(v, Opaque) for v in _walk(decoded)):
            continue
        assert bsonvec.canon(_plain(decoded)) == bsonvec.canon(_plain(reference)), name
        compared += 1
    assert compared > 250


def _walk(value: Any) -> list[Any]:
    if isinstance(value, dict):
        return [x for v in value.values() for x in _walk(v)]  # pyright: ignore[reportUnknownVariableType]
    if isinstance(value, list):
        return [x for v in value for x in _walk(v)]  # pyright: ignore[reportUnknownVariableType]
    return [value]
