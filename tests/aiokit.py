# SPDX-License-Identifier: Apache-2.0
"""Running an async test without a plugin: one event loop per test, and a check that no task of
the test outlives it (a leaked task is a connection or a timer nobody closed)."""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


# A test that waits for something that never comes (a wrong implementation, say) fails here instead
# of hanging the run.
TEST_SECONDS = 10.0


def run(scenario: Callable[[], Awaitable[T]]) -> T:
    async def main() -> T:
        before = {task for task in asyncio.all_tasks() if not task.done()}
        async with asyncio.timeout(TEST_SECONDS):
            result = await scenario()
        me = asyncio.current_task()
        leaked: set[asyncio.Task[object]] = set()
        # A peer's own work (a handshake the driver abandoned) ends within a moment; a task the
        # driver left behind does not.
        for _ in range(200):
            await asyncio.sleep(0.005)
            leaked = {task for task in asyncio.all_tasks() if not task.done() and task is not me}
            leaked -= before
            if not leaked:
                break
        assert not leaked, f"tasks outlived the test: {leaked}"
        return result

    return asyncio.run(main())


def aio(test: Callable[P, Awaitable[T]]) -> Callable[P, T]:
    """Makes ``async def test_x(...)`` a test that pytest runs on its own event loop."""

    @functools.wraps(test)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        return run(lambda: test(*args, **kwargs))

    return wrapper
