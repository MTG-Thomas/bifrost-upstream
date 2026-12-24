"""An executor's memory gate (#769 stage 6, src.worker.admission)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from unittest.mock import Mock

from src.services.memory_requests import MIB
from src.worker import admission as admission_module
from src.worker.admission import (
    LANDING_BYTES,
    LANDING_SECONDS,
    MAX_LANDING,
    START_PAUSE_SECONDS,
    UNPAUSED_STARTS,
    Admission,
)


def _gate(
    *,
    budget: int = 1000 * MIB,
    running: set[str] | None = None,
    growth: dict[str, int] | None = None,
    pressured: list[bool] | None = None,
    headroom: list[int] | None = None,
    read_at: float | None = None,
    on_room: Callable[[], None] = lambda: None,
) -> Admission:
    children = running if running is not None else set()
    grown = growth if growth is not None else {}
    pressure = pressured if pressured is not None else [False]
    room = headroom if headroom is not None else [0]
    return Admission(
        budget_bytes=budget,
        under_pressure=lambda: pressure[0],
        headroom=lambda: (room[0], time.monotonic() if read_at is None else read_at),
        running_workflow_ids=lambda: set(children),
        workflow_growth=lambda: dict(grown),
        on_room=on_room,
    )


def test_room_is_announced_when_memory_clears_or_a_run_ends() -> None:
    pressure, room = [False], Mock()
    gate = _gate(pressured=pressure, on_room=room)

    for pressure[0] in (False, True, True):
        gate.pressured()
    room.assert_not_called()

    for pressure[0] in (False, False):
        gate.pressured()
    room.assert_called_once_with()

    gate.workflow_ended()
    assert room.call_count == 2


def test_a_run_reserves_its_request_or_its_growth_when_larger() -> None:
    gate = _gate(running={"small", "grown"}, growth={"small": 10 * MIB, "grown": 300 * MIB})
    gate.hold("small", 64 * MIB, workflow=True)
    gate.hold("grown", 64 * MIB, workflow=True)
    gate.started("small")
    gate.started("grown")
    gate.hold("agent", 32 * MIB)

    assert gate.held_bytes() == 64 * MIB + 300 * MIB + 32 * MIB


def test_a_workflow_run_is_held_while_routed_and_until_its_child_ends() -> None:
    children: set[str] = set()
    gate = _gate(running=children)
    gate.hold("run", 100 * MIB, workflow=True)
    assert gate.held_bytes() == 100 * MIB, "no child yet: still being routed"

    children.add("run")
    gate.started("run")
    assert gate.held_bytes() == 100 * MIB

    children.clear()
    assert gate.held_bytes() == 0
    assert gate.starting_workflows() == 0


def test_request_bytes_reports_the_request_for_an_active_hold() -> None:
    gate = _gate()
    gate.hold("workflow", 100 * MIB, workflow=True)

    assert gate.request_bytes("workflow") == 100 * MIB
    gate.release("workflow")
    assert gate.request_bytes("workflow") is None


async def test_over_the_threshold_a_claim_takes_nothing() -> None:
    pressured = [True]
    gate = _gate(pressured=pressured)
    async with gate.claiming() as fits:
        assert fits is None

    pressured[0] = False
    async with gate.claiming() as fits:
        assert fits == 1000 * MIB


async def test_claims_are_serialized_so_two_loops_never_spend_the_same_bytes() -> None:
    gate = _gate(budget=100 * MIB)
    seen: list[int | None] = []

    async def claim(key: str) -> None:
        async with gate.claiming() as fits:
            seen.append(fits)
            await asyncio.sleep(0)  # the database claim
            gate.hold(key, 60 * MIB)

    await asyncio.gather(claim("a"), claim("b"))

    assert seen == [100 * MIB, 40 * MIB]


async def test_after_a_few_starts_claims_wait_for_the_last_start_to_land(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setattr(admission_module, "START_PAUSE_SECONDS", 0.05)
    children: set[str] = set()
    gate = _gate(running=children)
    for index in range(UNPAUSED_STARTS):
        gate.hold(f"task-{index}", MIB)
    gate.hold("run", MIB, workflow=True)

    claimed = asyncio.Event()

    async def claim() -> None:
        async with gate.claiming():
            claimed.set()

    waiter = asyncio.create_task(claim())
    await asyncio.sleep(0.15)
    assert not claimed.is_set(), "the last run is still being routed to its child"

    children.add("run")
    landed = time.monotonic()
    gate.started("run")
    await asyncio.wait_for(waiter, timeout=1)
    assert time.monotonic() - landed >= 0.05


async def test_the_first_starts_are_not_paused() -> None:
    gate = _gate()
    began = time.monotonic()
    for index in range(UNPAUSED_STARTS):
        async with gate.claiming():
            gate.hold(f"task-{index}", MIB)
    assert time.monotonic() - began < START_PAUSE_SECONDS


async def _claimed_at_once(gate: Admission) -> bool:
    claimed = asyncio.Event()

    async def claim() -> None:
        async with gate.claiming():
            claimed.set()

    waiter = asyncio.create_task(claim())
    await asyncio.sleep(START_PAUSE_SECONDS / 4)
    at_once = claimed.is_set()
    waiter.cancel()
    await asyncio.gather(waiter, return_exceptions=True)
    return at_once


async def test_measured_runs_start_without_a_pause_while_memory_has_room_for_them() -> None:
    running = {"a", "b", "c"}
    headroom = [3 * LANDING_BYTES]
    gate = _gate(running=running, headroom=headroom)
    gate.hold("a", 20 * MIB, workflow=True, measured=True)
    gate.hold("b", 20 * MIB, workflow=True, measured=True)
    gate.started("a")
    gate.started("b")
    gate.hold("c", 20 * MIB, workflow=True, measured=True)
    assert await _claimed_at_once(gate), "even while the last run is still being routed"

    headroom[0] -= 1
    assert not await _claimed_at_once(gate), "one byte short of room for all three"


async def test_a_claim_without_room_waits_out_the_pauses_skipped_before_it() -> None:
    keys = [f"run-{index}" for index in range(4)]
    headroom = [100 * LANDING_BYTES]
    gate = _gate(running=set(keys), headroom=headroom)
    began = time.monotonic()
    for key in keys:
        async with gate.claiming():
            gate.hold(key, 20 * MIB, workflow=True, measured=True)
        gate.started(key)
    assert time.monotonic() - began < START_PAUSE_SECONDS, "none of the four waited"

    headroom[0] = 0
    async with gate.claiming():
        assert time.monotonic() - began >= (len(keys) - 1) * START_PAUSE_SECONDS

    gate.started("run-0")
    gate.hold("task", MIB)
    paced = time.monotonic()
    async with gate.claiming():
        assert time.monotonic() - paced < 2 * START_PAUSE_SECONDS, "a paced start owes one pause"


async def test_runs_that_ended_no_longer_owe_their_pause() -> None:
    running = {f"run-{index}" for index in range(5)}
    gate = _gate(running=running)
    for key in sorted(running):
        gate.hold(key, 20 * MIB, workflow=True, measured=True)
        gate.started(key)
    running.clear()
    gate.held_bytes()

    for index in range(UNPAUSED_STARTS):
        gate.hold(f"task-{index}", MIB)
    began = time.monotonic()
    async with gate.claiming():
        assert time.monotonic() - began < 2 * START_PAUSE_SECONDS


def test_only_a_few_runs_land_at_once_however_much_memory_is_free() -> None:
    running = {f"run-{index}" for index in range(MAX_LANDING)}
    gate = _gate(running=running, headroom=[100 * LANDING_BYTES])
    for index, key in enumerate(sorted(running)):
        assert gate._room_to_land(), f"{index} landing"
        gate.hold(key, 20 * MIB, workflow=True, measured=True)
        gate.started(key)

    assert not gate._room_to_land()


async def test_a_run_with_a_large_request_needs_room_for_that_request() -> None:
    gate = _gate(running={"big"}, headroom=[2 * LANDING_BYTES])
    gate.hold("big", 2 * LANDING_BYTES, workflow=True, measured=True)
    gate.hold("small", 20 * MIB, workflow=True, measured=True)

    assert not gate._room_to_land()


async def test_an_assumed_request_keeps_the_pause_however_much_memory_is_free() -> None:
    gate = _gate(running={"known", "new"}, headroom=[100 * LANDING_BYTES])
    gate.hold("known", 20 * MIB, workflow=True, measured=True)
    gate.hold("new", 64 * MIB, workflow=True)
    gate.started("known")
    gate.started("new")

    assert not await _claimed_at_once(gate)


def test_a_start_is_landing_until_a_later_reading_can_show_it() -> None:
    now = time.monotonic()
    for read_at, landed in ((now, False), (now + 2 * LANDING_SECONDS, True)):
        gate = _gate(running={"run"}, headroom=[0], read_at=read_at)
        gate.hold("run", 20 * MIB, workflow=True, measured=True)
        gate.started("run")
        assert gate._room_to_land() is landed
