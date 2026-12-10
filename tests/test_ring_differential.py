# SPDX-License-Identifier: Apache-2.0
"""The differential check of unit 14: 20,000 seeded ring requests, encoded by this driver and by
ringvec (the Go codec that writes the wire) and compared byte for byte, plus the self-check that
says the comparison can fail: flipping one byte of the encoding the driver produced turns every
sampled request red.
The generator, the seed and the input format are in tests/ringdifferential.py."""

from __future__ import annotations

import pytest

import ringdifferential


def test_20000_seeded_requests_equal_ringvec() -> None:
    requests = ringdifferential.seeded_requests()
    assert len(requests) == ringdifferential.COUNT
    # Every opcode a driver writes is in the run, so a form that drops out is a failure and not a
    # smaller run that still passes.
    assert ringdifferential.request_kinds(requests) == {
        ringdifferential.RING_KEYED,
        ringdifferential.RING_LIST,
        ringdifferential.RING_COUNT,
        ringdifferential.RING_ADMIN,
        ringdifferential.RING_GET_MANY,
    }
    try:
        reference = ringdifferential.Differential(ringdifferential.ringvec_binary())
    except ringdifferential.RingvecMissing as missing:
        pytest.skip(str(missing))
    mismatches = reference.compare(requests)
    assert not mismatches, ringdifferential.describe(mismatches)


def test_the_same_seed_generates_the_same_requests() -> None:
    first = ringdifferential.seeded_requests(count=32)
    second = ringdifferential.seeded_requests(count=32)
    assert first == second


def test_the_check_goes_red_when_one_byte_of_one_encoder_is_flipped() -> None:
    sample = ringdifferential.seeded_requests(count=64)
    try:
        reference = ringdifferential.Differential(ringdifferential.ringvec_binary())
    except ringdifferential.RingvecMissing as missing:
        pytest.skip(str(missing))
    assert reference.compare(sample) == []
    mismatches = reference.compare(sample, encode=ringdifferential.flip_last_byte)
    assert len(mismatches) == len(sample), ringdifferential.describe(mismatches, limit=2)
