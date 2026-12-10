# SPDX-License-Identifier: Apache-2.0
"""The contract step file of unit 14, held to the surface it claims: one row per public method of
the ring clients and no row that names nothing. It needs no server, so a method the file forgets
fails here before the live test ever runs; the live test (tests/test_ring_live.py) runs the rows
against a real three-node ring. The Go driver's TestRingTableNamesEveryExportedMethod is the
reference: the table and the surface are checked against each other in both directions."""

from __future__ import annotations

import ringcontract
from hoarddb.ring import RingBucket, RingClient, RingEntity, RingStore
from hoarddb.ring.blocking import (
    BlockingBucket,
    BlockingClient,
    BlockingEntity,
    BlockingStore,
)
from ringsurface import public_methods

CLASSES: dict[str, tuple[type, ...]] = {
    ringcontract.ASYNCIO: (RingClient, RingBucket, RingEntity, RingStore),
    ringcontract.BLOCKING: (BlockingClient, BlockingBucket, BlockingEntity, BlockingStore),
}


def surface(leg: str) -> set[str]:
    """Every public method of the four classes of ``leg``, as ``Class.method``."""
    return {f"{type_.__name__}.{name}" for type_ in CLASSES[leg] for name in public_methods(type_)}


def named(leg: str) -> list[str]:
    """The methods the step file names for ``leg``, in table order. A row is named the way the
    asyncio surface is, so the blocking twin is the same name with the class renamed. A row that
    names a module function (read_document) is nobody's method and is left out here."""
    rows = [step.method for step in ringcontract.steps() if leg in step.legs and "." in step.method]
    if leg == ringcontract.ASYNCIO:
        return rows
    return [row.replace("Ring", "Blocking", 1) for row in rows]


def test_the_one_module_function_is_called_too() -> None:
    names = [step.method for step in ringcontract.steps()]
    assert names.count("read_document") == 1


def test_every_public_method_has_one_row() -> None:
    for leg in ringcontract.LEGS:
        expected = surface(leg)
        rows = named(leg)
        assert sorted(rows) == sorted(expected), (
            f"{leg}: the step file names no row for {sorted(expected - set(rows))} and names "
            f"{sorted(set(rows) - expected)}, which the surface does not have"
        )


def test_no_row_names_a_method_twice() -> None:
    rows = [step.method for step in ringcontract.steps()]
    assert len(rows) == len(set(rows)), "a method is called by two rows of the table"


def test_the_blocking_close_is_the_async_aclose() -> None:
    # The blocking client has close where the asyncio client has close and aclose; the parity
    # test (test_ring_blocking.py) holds the surfaces together, and this holds the step file to
    # the one difference.
    blocking = surface(ringcontract.BLOCKING)
    asyncio_ = surface(ringcontract.ASYNCIO)
    assert "BlockingClient.close" in blocking
    assert "RingClient.aclose" in asyncio_
    assert "BlockingClient.aclose" not in blocking
    assert {name.replace("Blocking", "Ring", 1) for name in blocking} == (
        asyncio_ - {"RingClient.aclose"}
    )
