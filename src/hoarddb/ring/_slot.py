# SPDX-License-Identifier: Apache-2.0
"""The placement key of a keyed document and the slot it lives in: the top 13 bits of the xxHash64
of the key. A wrong slot reads and writes the wrong owner with no error, so the hash is the
published algorithm (seed 0), written here by hand because this package takes no dependency for
it, and held to the server's own placements by tests/test_ring_slot.py."""

from __future__ import annotations

import struct
from typing import Final

from hoarddb.ring._constants import LIMIT
from hoarddb.ring._primitives import encode_uvarint

SLOT_SHIFT: Final = 51
MASK: Final = 2**64 - 1
PRIME1: Final = 11400714785074694791
PRIME2: Final = 14029467366897019727
PRIME3: Final = 1609587929392839161
PRIME4: Final = 9650029242287828579
PRIME5: Final = 2870177450012600261
SLOTS: Final = LIMIT["Slots"]

_LANES = struct.Struct("<4Q")
_LANE = struct.Struct("<Q")
_HALF_LANE = struct.Struct("<I")


def _rotate_left(value: int, bits: int) -> int:
    return ((value << bits) | (value >> (64 - bits))) & MASK


def _round(accumulator: int, lane: int) -> int:
    """Folds one 8-byte lane into an accumulator."""
    return (_rotate_left((accumulator + lane * PRIME2) & MASK, 31) * PRIME1) & MASK


def _merge_round(hash_value: int, accumulator: int) -> int:
    """Folds one accumulator into the hash of an input of 32 bytes or more."""
    return (((hash_value ^ _round(0, accumulator)) * PRIME1) + PRIME4) & MASK


def ring_xxh64(data: bytes) -> int:
    """xxHash64 with seed 0."""
    length = len(data)
    at = 0
    if length >= 32:
        acc1 = (PRIME1 + PRIME2) & MASK
        acc2 = PRIME2
        acc3 = 0
        acc4 = (0 - PRIME1) & MASK
        while length - at >= 32:
            lane1, lane2, lane3, lane4 = _LANES.unpack_from(data, at)
            acc1 = _round(acc1, lane1)
            acc2 = _round(acc2, lane2)
            acc3 = _round(acc3, lane3)
            acc4 = _round(acc4, lane4)
            at += 32
        digest = (
            _rotate_left(acc1, 1)
            + _rotate_left(acc2, 7)
            + _rotate_left(acc3, 12)
            + _rotate_left(acc4, 18)
        ) & MASK
        for accumulator in (acc1, acc2, acc3, acc4):
            digest = _merge_round(digest, accumulator)
    else:
        digest = PRIME5
    digest = (digest + length) & MASK
    while length - at >= 8:
        digest ^= _round(0, _LANE.unpack_from(data, at)[0])
        digest = (_rotate_left(digest, 27) * PRIME1 + PRIME4) & MASK
        at += 8
    if length - at >= 4:
        digest ^= (_HALF_LANE.unpack_from(data, at)[0] * PRIME1) & MASK
        digest = (_rotate_left(digest, 23) * PRIME2 + PRIME3) & MASK
        at += 4
    while at < length:
        digest ^= (data[at] * PRIME5) & MASK
        digest = (_rotate_left(digest, 11) * PRIME1) & MASK
        at += 1
    digest ^= digest >> 33
    digest = (digest * PRIME2) & MASK
    digest ^= digest >> 29
    digest = (digest * PRIME3) & MASK
    digest ^= digest >> 32
    return digest


def ring_placement_key(database: str, bucket: str, encoded_id: bytes) -> bytes:
    """The placement key of one document: the database name and the bucket name, each behind a
    uvarint length, then the encoded id. The lengths keep ("ab", "c") and ("a", "bc") apart, as the
    server's own placement key does."""
    database_bytes = database.encode("utf-8")
    bucket_bytes = bucket.encode("utf-8")
    return (
        encode_uvarint(len(database_bytes))
        + database_bytes
        + encode_uvarint(len(bucket_bytes))
        + bucket_bytes
        + encoded_id
    )


def ring_slot(database: str, bucket: str, encoded_id: bytes) -> int:
    """The slot of a document in a table of 8192 slots."""
    return ring_xxh64(ring_placement_key(database, bucket, encoded_id)) >> SLOT_SHIFT
