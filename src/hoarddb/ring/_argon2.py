# SPDX-License-Identifier: Apache-2.0
"""Argon2id for the login, from argon2-cffi (docs/dependency-argon2-cffi.md). This is the only
module that imports it, and it calls one function: ``argon2.low_level.hash_secret_raw`` with
``Type.ID``. The driver writes no Argon2 and no BLAKE2 of its own.
"""

from __future__ import annotations

import asyncio
from typing import Final

from argon2.low_level import Type, hash_secret_raw

from hoarddb.ring._scram import ScramParams

# What the Argon2 algorithm itself requires (RFC 9106 section 3.1): the least tag, and the least
# memory, which is eight blocks of 1 KiB per lane.
_MIN_TAG_LENGTH: Final = 4
_MIN_MEMORY_KIB_PER_LANE: Final = 8


def argon2id(
    password: bytes,
    salt: bytes,
    *,
    iterations: int,
    memory_kib: int,
    parallelism: int,
    tag_length: int = 32,
) -> bytes:
    """The Argon2id tag (version 0x13) of ``password`` and ``salt``. Raises ValueError, naming the
    argument, for an input the algorithm cannot take, before any memory is allocated."""
    if parallelism < 1:
        raise ValueError(f"parallelism is {parallelism}, and Argon2 needs at least 1 lane")
    if iterations < 1:
        raise ValueError(f"iterations is {iterations}, and Argon2 needs at least 1 pass")
    if memory_kib < _MIN_MEMORY_KIB_PER_LANE * parallelism:
        raise ValueError(
            f"memory is {memory_kib} KiB, and Argon2 needs at least "
            f"{_MIN_MEMORY_KIB_PER_LANE * parallelism} KiB for {parallelism} lanes"
        )
    if tag_length < _MIN_TAG_LENGTH:
        raise ValueError(f"the tag length is {tag_length}, and Argon2 needs at least 4 bytes")
    return hash_secret_raw(
        secret=password,
        salt=salt,
        time_cost=iterations,
        memory_cost=memory_kib,
        parallelism=parallelism,
        hash_len=tag_length,
        type=Type.ID,
    )


async def derive_salted_password(password: bytes, salt: bytes, params: ScramParams) -> bytes:
    """The salted password of a login, derived in the loop's default executor: the call takes about
    0.1 s and 64 MiB or more, and the loop must keep serving the connections meanwhile (the cffi
    call releases the GIL)."""
    return await asyncio.get_running_loop().run_in_executor(
        None,
        lambda: argon2id(
            password,
            salt,
            iterations=params.iterations,
            memory_kib=params.memory_kib,
            parallelism=params.parallelism,
        ),
    )
