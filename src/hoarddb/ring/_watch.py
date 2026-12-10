# SPDX-License-Identifier: Apache-2.0
"""The one background task of a client that holds a view, on one interval. Every ``redial_every`` it
dials the members the client cannot reach, so a node that came back is used again without a call
having to fail on it first. Every ``poll_every`` it asks whether the view changed, and it asks at
once when a refusal said the view is old (``wake``), though never more often than once per redial
period: a cluster that is moving slots answers many requests that way in the same second. The Go
driver's watch is the reference.

It is one task, and ``stop`` cancels it (``astop`` also waits for it), so a closed client leaves no
task and no timer. Rounds run one at a time on the task itself: a tick or a wake that comes while
one runs is served by the round after it.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final

from hoarddb.ring._errors import NotOwnerError, StaleEpochError

# How often a member this client marked dead or capped is dialled, to learn that it is back, in
# seconds.
DEAD_REDIAL_EVERY: Final = 5.0
# How often the background asks whether the view changed, in seconds.
TOPOLOGY_POLL_EVERY: Final = 120.0
# A timer can fire a moment before the clock says the period is over; a tick that early still
# counts.
_TICK_SLACK: Final = 0.002


def stale_view(error: object) -> bool:
    """Whether ``error`` says the view the request was routed with is old: the node is not the
    owner, or the cluster's epoch moved. A lapsed lease also asks for a fetch, from the retry loop,
    because the cluster is electing an owner and the view may be about to change."""
    return isinstance(error, NotOwnerError | StaleEpochError)


@dataclass(frozen=True, slots=True)
class BackgroundOptions:
    """The periods and the two jobs. Both jobs must not raise: they own their errors, and a failed
    round is tried again on the next tick."""

    redial_every: float
    poll_every: float
    # Dials the members this client cannot reach.
    redial: Callable[[], Awaitable[None]]
    # Asks whether the view changed.
    poll: Callable[[], Awaitable[None]]


class Background:
    """The loop. Make one with the periods and the jobs, ``start`` it with the first view."""

    def __init__(self, options: BackgroundOptions) -> None:
        self._options = options
        self._task: asyncio.Task[None] | None = None
        self._started = False
        self._stopped = False
        self._woken = asyncio.Event()
        self._last_redial = 0.0
        self._last_poll = 0.0
        # So the first refusal that asks for a refresh gets one at once.
        self._last_refresh = float("-inf")
        self._refresh_waiting = False

    @property
    def started(self) -> bool:
        """Whether the background was ever started: a client that never holds a view never starts
        one."""
        return self._started

    @property
    def running(self) -> bool:
        """Whether the task is alive."""
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        """Starts the task. Starting twice is starting once."""
        if self._started:
            return
        self._started = True
        self._last_redial = time.monotonic()
        self._last_poll = self._last_redial
        self._task = asyncio.get_running_loop().create_task(self._loop())

    def wake(self) -> None:
        """Asks the loop to fetch the view now. It never blocks: one request waiting is enough, and
        a client with no loop has nobody listening."""
        if not self._started or self._stopped:
            return
        self._refresh_waiting = True
        self._woken.set()

    def stop(self) -> None:
        """Ends the loop for good: the task is cancelled, and a round in progress is cancelled
        with it. Safe to call twice."""
        self._stopped = True
        if self._task is not None:
            self._task.cancel()

    async def astop(self) -> None:
        """``stop``, then waits until the task has ended."""
        self.stop()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)

    async def _loop(self) -> None:
        tick = min(self._options.redial_every, self._options.poll_every)
        next_tick = time.monotonic() + tick
        while not self._stopped:
            try:
                async with asyncio.timeout(max(0.0, next_tick - time.monotonic())):
                    await self._woken.wait()
            except TimeoutError:
                next_tick = max(next_tick + tick, time.monotonic())
            self._woken.clear()
            await self._round()

    async def _round(self) -> None:
        options = self._options
        now = time.monotonic()
        if now - self._last_redial >= options.redial_every - _TICK_SLACK:
            self._last_redial = now
            await options.redial()
        early = (
            self._refresh_waiting and now - self._last_refresh >= options.redial_every - _TICK_SLACK
        )
        if early or now - self._last_poll >= options.poll_every - _TICK_SLACK:
            if early:
                self._refresh_waiting = False
                self._last_refresh = now
            self._last_poll = now
            await options.poll()
