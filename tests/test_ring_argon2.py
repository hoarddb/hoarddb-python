# SPDX-License-Identifier: Apache-2.0
"""Argon2id, from argon2-cffi (docs/dependency-argon2-cffi.md): the driver hand-writes none of it.
The reference is the rows of scram-argon2id.json: the salted password the server's own code
derives at the production cost. Node proves its own Argon2id against the RFC 9106 vector and
node:crypto; this driver has no code of its own to prove, so what is tested is that the right
function is called with the right arguments, and that the event loop is left alone while it runs."""

from __future__ import annotations

import asyncio
import base64
from typing import Any

import pytest

import scramvec
from hoarddb.ring._argon2 import argon2id, derive_salted_password
from hoarddb.ring._scram import ScramParams

ROWS = scramvec.load_scram()["exchanges"]


@pytest.mark.parametrize("row", ROWS, ids=lambda row: str(row["name"]))
def test_argon2id_at_the_production_cost_derives_the_salted_password_of_each_exchange_row(
    row: dict[str, Any],
) -> None:
    salted = argon2id(
        row["password"].encode(),
        base64.b64decode(row["salt"]),
        iterations=row["iterations"],
        memory_kib=row["memory_kib"],
        parallelism=row["parallelism"],
    )
    assert salted.hex() == row["salted_password"]


def test_the_tag_length_is_the_one_asked_for() -> None:
    salt = bytes(16)
    short = argon2id(b"pw", salt, iterations=1, memory_kib=64, parallelism=1, tag_length=16)
    long = argon2id(b"pw", salt, iterations=1, memory_kib=64, parallelism=1, tag_length=48)
    assert (len(short), len(long)) == (16, 48)
    assert argon2id(b"pw", salt, iterations=1, memory_kib=64, parallelism=1) != short


def test_it_is_argon2id_and_not_argon2i_or_argon2d() -> None:
    from argon2.low_level import Type, hash_secret_raw

    salt = bytes(16)
    ours = argon2id(b"pw", salt, iterations=2, memory_kib=64, parallelism=1)
    for kind in (Type.I, Type.D):
        other = hash_secret_raw(b"pw", salt, 2, 64, 1, 32, kind)
        assert other != ours
    assert hash_secret_raw(b"pw", salt, 2, 64, 1, 32, Type.ID) == ours


@pytest.mark.parametrize(
    ("change", "pattern"),
    [
        ({"parallelism": 0}, "parallelism"),
        ({"iterations": 0}, "iterations"),
        ({"memory_kib": 7}, "memory"),
        ({"tag_length": 3}, "tag length"),
    ],
)
def test_an_input_argon2_cannot_take_is_refused_before_any_work(
    change: dict[str, int], pattern: str
) -> None:
    arguments: dict[str, int] = {
        "iterations": 3,
        "memory_kib": 64,
        "parallelism": 1,
        "tag_length": 32,
    }
    arguments.update(change)
    with pytest.raises(ValueError, match=pattern):
        argon2id(b"pw", bytes(16), **arguments)


def test_the_derivation_runs_off_the_event_loop() -> None:
    row = ROWS[0]
    params = ScramParams(row["iterations"], row["memory_kib"], row["parallelism"])

    async def scenario() -> tuple[bytes, int]:
        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.001)
                ticks += 1

        task = asyncio.create_task(ticker())
        try:
            salted = await derive_salted_password(
                row["password"].encode(), base64.b64decode(row["salt"]), params
            )
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        return salted, ticks

    salted, ticks = asyncio.run(scenario())
    assert salted.hex() == row["salted_password"]
    assert ticks >= 5, f"the loop ticked {ticks} times during a derivation that takes ~0.1 s"
