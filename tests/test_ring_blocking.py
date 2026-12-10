# SPDX-License-Identifier: Apache-2.0
"""The blocking client (unit 13, owner ruling 5): a thin wrapper over the asyncio client that runs
its calls on one event loop in a helper thread. Its surface is the async surface with the same
names, parameters, defaults and docstrings; a call returns what the async call returns and raises
what it raises; a client shared by threads is safe; closing it leaves no thread behind."""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Generator
from contextlib import contextmanager

import pytest

from hoarddb import errors
from hoarddb.ring import (
    RingBatch,
    RingBucket,
    RingClient,
    RingEntity,
    RingFieldDecl,
    RingStore,
    read_document,
)
from hoarddb.ring.blocking import (
    BlockingBatch,
    BlockingBucket,
    BlockingClient,
    BlockingEntity,
    BlockingStore,
)
from quickstartrig import QuickstartRig, quickstart_rig
from ringsurface import public_methods

PAIRS = [
    (RingBatch, BlockingBatch),
    (RingClient, BlockingClient),
    (RingBucket, BlockingBucket),
    (RingEntity, BlockingEntity),
    (RingStore, BlockingStore),
]


def as_async(annotation: object) -> str:
    """An annotation as text, with the blocking class names read as their async twins."""
    return str(annotation).replace("Blocking", "Ring")


@pytest.mark.parametrize(("twin", "blocking"), PAIRS, ids=lambda pair: pair.__name__)
def test_the_blocking_surface_is_the_async_surface(twin: type, blocking: type) -> None:
    # aclose is the async twin of the blocking close; the close of each says what else it ends, so
    # its docstring is the one that is not copied.
    async_methods = {
        name: method for name, method in public_methods(twin).items() if name != "aclose"
    }
    sync_methods = public_methods(blocking)
    assert sorted(sync_methods) == sorted(async_methods)
    for name, method in async_methods.items():
        mirror = sync_methods[name]
        assert not inspect.iscoroutinefunction(mirror), f"{name} blocks, it is not a coroutine"
        wanted = inspect.signature(method)
        got = inspect.signature(mirror)
        assert list(got.parameters) == list(wanted.parameters), name
        for parameter, other in zip(
            got.parameters.values(), wanted.parameters.values(), strict=True
        ):
            assert parameter.kind == other.kind, f"{name}({parameter.name})"
            assert parameter.default == other.default, f"{name}({parameter.name})"
            assert as_async(parameter.annotation) == as_async(other.annotation), name
        if name not in ("bucket", "entity", "store", "dial"):
            assert as_async(got.return_annotation) == as_async(wanted.return_annotation), name
        if name != "close":
            assert mirror.__doc__ == method.__doc__, f"the docstring of {name} is its twin's"


@contextmanager
def hosted_rig() -> Generator[QuickstartRig]:
    """The one-node fake ring on an event loop of its own, so that a blocking call in the test's
    thread cannot starve it."""
    ready = threading.Event()
    done = threading.Event()
    holder: list[QuickstartRig] = []
    failures: list[BaseException] = []

    async def serve() -> None:
        async with quickstart_rig() as rig:
            holder.append(rig)
            ready.set()
            while not done.is_set():
                await asyncio.sleep(0.01)
        # asyncio.run ends the loop at once: let the transports of the rig finish closing.
        await asyncio.sleep(0.05)

    def run() -> None:
        try:
            asyncio.run(serve())
        except BaseException as failure:  # reported to the test, which owns the verdict
            failures.append(failure)
            ready.set()

    thread = threading.Thread(target=run, name="test-rig", daemon=True)
    thread.start()
    assert ready.wait(30), "the rig did not start"
    assert not failures, failures
    try:
        yield holder[0]
    finally:
        done.set()
        thread.join(30)
        assert not thread.is_alive()


def dial(rig: QuickstartRig) -> BlockingClient:
    return BlockingClient.dial(
        address=rig.address,
        password=rig.password,
        fingerprint=rig.fingerprint,
        use_known_servers=False,
    )


def loop_threads() -> list[threading.Thread]:
    return [thread for thread in threading.enumerate() if thread.name.startswith("hoarddb-")]


def test_a_blocking_call_returns_what_the_async_call_returns_and_raises_what_it_raises() -> None:
    with hosted_rig() as rig:
        client = dial(rig)
        try:
            client.create_database("app", if_not_exists=True)
            client.create_bucket(
                "app",
                "User",
                [RingFieldDecl("Name", "string"), RingFieldDecl("Purchases", "fifoStore")],
            )
            ada = client.bucket("app", "User")["ada"]
            ada.upsert({"Name": "Ada"})
            purchases = ada.store("Purchases")
            with pytest.raises(errors.NotFoundError):
                purchases.pop()
            purchases.push({"item": "coffee"})
            assert read_document(ada.get())["Name"] == "Ada"
            assert read_document(purchases.pop())["item"] == "coffee"
            assert client.next_request_id() != client.next_request_id()
        finally:
            client.close()
    assert loop_threads() == [], "closing the client ends its thread"


def test_a_client_shared_by_threads_serves_each_call_once() -> None:
    with hosted_rig() as rig:
        client = dial(rig)
        try:
            client.create_database("app")
            client.create_bucket("app", "User", [RingFieldDecl("Name", "string")])
            users = client.bucket("app", "User")
            failures: list[BaseException] = []

            def work(number: int) -> None:
                try:
                    users[f"u{number}"].upsert({"Name": f"n{number}"})
                except BaseException as failure:  # handed to the test thread below
                    failures.append(failure)

            threads = [threading.Thread(target=work, args=(number,)) for number in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(30)
            assert failures == []
            assert rig.seen.count("upsert") == 8
        finally:
            client.close()


def test_close_twice_is_safe_and_a_closed_client_says_so() -> None:
    with hosted_rig() as rig:
        client = dial(rig)
        client.close()
        client.close()
        with pytest.raises(errors.ClientClosedError):
            client.create_database("app")
    assert loop_threads() == []


def test_a_failed_dial_leaves_no_thread_behind() -> None:
    with pytest.raises(errors.ConfigError, match="password"):
        BlockingClient.dial(address="127.0.0.1:1", password=None, use_known_servers=False)
    assert loop_threads() == []
