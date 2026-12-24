"""How an executor admits work by memory (#769 stage 6).

Every kind of work (workflow runs, agent runs, summaries, local platform
jobs and services) is admitted through one gate:

1. Work reserves memory: its request, or what a running workflow run has
   actually grown by if that is more.
2. An executor claims work only while the work's request fits its free
   budget (budget minus what it holds) and its real memory is under the
   threshold, and only while its claims are open (a remote executor closes
   them while a reconnected launcher's inventory is reconciled).
3. Once it holds ``UNPAUSED_STARTS`` pieces of work, it waits
   ``START_PAUSE_SECONDS`` after each start (a workflow run starts when its
   child is forked) before claiming again, so the real-memory check sees
   what the last start did (Temporal's ``rampThrottle``).
4. It skips that wait while real memory clearly has room for the work it
   cannot show yet, which is what started less than ``LANDING_SECONDS``
   before the last reading: all of it workflow runs with a measured request,
   fewer than ``MAX_LANDING`` of them, and ``LANDING_BYTES`` free for each
   (a run can take far more than its workflow's earlier runs). A skipped
   wait is only put off: without that room, the next claim first waits out
   the pauses skipped in the last ``LANDING_SECONDS``.

Claims are serialized: a loop reads the free budget, claims from PostgreSQL
and holds the claimed request inside ``claiming()``, so two loops never
spend the same free bytes. See docs/plans/2026-10-23-769-stage6-resource-requests.md.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

from src.services.memory_requests import MIB

logger = logging.getLogger(__name__)

UNPAUSED_STARTS = 2
START_PAUSE_SECONDS = 0.1
# A run may wait on a call before it loads its data, so a reading soon after
# its start does not show what it will take.
LANDING_SECONDS = 1.0
LANDING_BYTES = 256 * MIB
# Simulated bursts of runs that outgrow their request cause as many memory
# stops with these values as with a pause after every start; six or more
# landing at once cause more on 4 GiB workers.
MAX_LANDING = 5


@dataclass
class _Hold:
    request_bytes: int
    # A workflow run is held from its claim until its child ends; while it
    # is still being routed to a child, it counts as starting.
    workflow: bool
    # When the work started (monotonic seconds); None while a workflow run is
    # still being routed.
    started_at: float | None
    # Whether the request was measured (or declared) rather than assumed.
    measured: bool

    @property
    def starting(self) -> bool:
        return self.started_at is None


class Admission:
    def __init__(
        self,
        *,
        budget_bytes: int,
        under_pressure: Callable[[], bool],
        headroom: Callable[[], tuple[int, float]],
        running_workflow_ids: Callable[[], set[str]],
        workflow_growth: Callable[[], dict[str, int]],
        claims_open: Callable[[], bool] = lambda: True,
        on_room: Callable[[], None] = lambda: None,
    ) -> None:
        """``under_pressure`` and ``headroom`` read real memory: whether it is
        over the threshold, and how many bytes below it is with the monotonic
        time of that reading.
        ``running_workflow_ids`` and ``workflow_growth`` come from the
        process pool: the runs whose children are alive, and how much each
        has grown since it started. ``claims_open`` is false while the
        executor may not take new work for a reason other than memory.
        ``on_room`` is called when memory may have become free, so a full
        executor claims at once instead of when it next looks for work."""
        self.budget_bytes = budget_bytes
        self._under_pressure = under_pressure
        self._headroom = headroom
        self._claims_open = claims_open
        self._on_room = on_room
        self._running_workflow_ids = running_workflow_ids
        self._workflow_growth = workflow_growth
        self._holds: dict[str, _Hold] = {}
        self._lock = asyncio.Lock()
        self._closed = False
        # When every start so far has had its pause (monotonic seconds).
        self._paused_until = 0.0
        self._pressured = False

    def held_bytes(self) -> int:
        """What the held work reserves (rule 1)."""
        running = self._running_workflow_ids()
        for key in [k for k, h in self._holds.items() if h.workflow and not h.starting]:
            if key not in running:
                del self._holds[key]
        growth = self._workflow_growth()
        return sum(
            max(hold.request_bytes, growth.get(key, 0)) if hold.workflow else hold.request_bytes
            for key, hold in self._holds.items()
        )

    def free_bytes(self) -> int:
        return max(0, self.budget_bytes - self.held_bytes())

    def request_bytes(self, key: str) -> int | None:
        """Return the original request held for ``key``, if it is active."""
        hold = self._holds.get(key)
        return hold.request_bytes if hold is not None else None

    def pressured(self) -> bool:
        """Real memory over the threshold; reports each change."""
        pressured = self._under_pressure()
        if pressured != self._pressured:
            self._pressured = pressured
            if pressured:
                logger.warning("Executor is over its memory threshold; claiming nothing new")
            else:
                logger.info("Executor is back under its memory threshold")
                self._on_room()
        return pressured

    def close_claims(self) -> None:
        """Permanently close admission without interrupting an active claim."""
        self._closed = True

    async def wait_for_claims(self) -> None:
        """Wait for a claim already inside the closed gate to settle."""
        async with self._lock:
            pass

    @asynccontextmanager
    async def claiming(self) -> AsyncIterator[int | None]:
        """Claim one piece of work: yields the bytes a claim may take, or
        None while claims are closed or memory is over the threshold (claim
        nothing). Hold what was claimed before leaving the block."""
        async with self._lock:
            await self._pace()
            if self._closed or not self._claims_open():
                yield None
                return
            yield None if self.pressured() else self.free_bytes()

    def _room_to_land(self) -> bool:
        """Rule 4: whether the next claim may skip its wait."""
        headroom, read_at = self._headroom()
        landing = [
            hold for hold in self._holds.values()
            if hold.started_at is None or hold.started_at > read_at - LANDING_SECONDS
        ]
        return (
            len(landing) < MAX_LANDING
            and all(hold.measured for hold in landing)
            and headroom >= sum(max(hold.request_bytes, LANDING_BYTES) for hold in landing)
        )

    async def _pace(self) -> None:
        """Rules 3 and 4: wait for what has started to land, unless there is
        room for it."""
        while not self._closed and len(self._holds) >= UNPAUSED_STARTS:
            if self._room_to_land():
                return
            starting = any(hold.starting for hold in self._holds.values())
            remaining = self._paused_until - time.monotonic()
            if not starting and remaining <= 0:
                return
            await asyncio.sleep(START_PAUSE_SECONDS if starting else min(remaining, START_PAUSE_SECONDS))
            # Work that ended meanwhile no longer counts.
            self.held_bytes()

    def _pause_after_start(self) -> float:
        """Owe one more pause; returns the time of this start."""
        now = time.monotonic()
        owed = max(0.0, self._paused_until - now) if len(self._holds) > UNPAUSED_STARTS else 0.0
        self._paused_until = now + min(owed + START_PAUSE_SECONDS, LANDING_SECONDS)
        return now

    def hold(
        self, key: str, request_bytes: int, *, workflow: bool = False, measured: bool = False
    ) -> None:
        """Hold claimed work's request. A workflow run starts when its child
        is forked (``started``); other work has started once held.
        ``measured`` marks a request known from earlier runs (rule 4)."""
        hold = _Hold(request_bytes, workflow=workflow, started_at=None, measured=measured)
        self._holds[key] = hold
        if not workflow:
            hold.started_at = self._pause_after_start()

    def started(self, key: str) -> None:
        """A workflow run's child is forked (or routing ended): from here it
        is held until the child ends."""
        hold = self._holds.get(key)
        if hold is not None and hold.starting:
            hold.started_at = self._pause_after_start()

    def workflow_ended(self) -> None:
        """A workflow run's child ended: what it held is free."""
        self._on_room()

    def release(self, key: str) -> None:
        self._holds.pop(key, None)

    def starting_workflows(self) -> int:
        """Claimed workflow runs not yet routed to a child."""
        return sum(1 for hold in self._holds.values() if hold.workflow and hold.starting)


__all__ = ["Admission", "LANDING_BYTES", "LANDING_SECONDS", "MAX_LANDING", "START_PAUSE_SECONDS", "UNPAUSED_STARTS"]
