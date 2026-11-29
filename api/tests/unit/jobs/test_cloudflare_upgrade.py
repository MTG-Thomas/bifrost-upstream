from asyncio import CancelledError, Event, timeout
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.jobs.platform import cloudflare_enable
from src.jobs.platform.base import PlatformJobCancelled, PlatformJobContext, PlatformJobRequiresAction
from src.jobs.platform.cloudflare_capacity import _replacement_revision
from src.models.orm.cloudflare_capacity import CloudflareInstallation
from src.services.worker_pool.cloudflare_policy import workers_release_error
from src.services.worker_pool.cloudflare_release import WorkersReleaseOrder
from src.services.worker_pool.cloudflare_tunnel import TunnelUnavailable


def test_replacement_requires_a_new_artifact_or_cutover_marker() -> None:
    order = WorkersReleaseOrder("1.3.0", 100)
    row = CloudflareInstallation(
        desired_revision=4, deployed_revision=3, admitted_revision=None, drain_required=False,
        policy={"bounds_release": "active"}, workers_release_version=order.version,
        workers_release_sequence=order.sequence, workers_release_digest="active",
    )
    assert _replacement_revision(row, "active", order) is None
    row.drain_required = True
    assert _replacement_revision(row, "active", order) == 5
    row.drain_required = False
    assert _replacement_revision(row, "hotfix", WorkersReleaseOrder("1.2.5", 101)) is None
    assert _replacement_revision(row, "conflict", WorkersReleaseOrder("1.3.0", 102)) is None
    assert workers_release_error(row, "hotfix", WorkersReleaseOrder("1.2.5", 101)) == "CF_RELEASE_DOWNGRADE"
    assert workers_release_error(row, "conflict", WorkersReleaseOrder("1.3.0", 102)) == "CF_RELEASE_CONFLICT"
    assert _replacement_revision(row, "active", WorkersReleaseOrder("1.3.0", 102)) is None
    assert _replacement_revision(row, "new", WorkersReleaseOrder("1.4.0", 1)) == 5


def test_semver_precedes_build_sequence() -> None:
    assert WorkersReleaseOrder("1.3.0-rc.2", 100).key < WorkersReleaseOrder("1.3.0-rc.10", 1).key
    assert WorkersReleaseOrder("1.3.0-rc.10", 100).key < WorkersReleaseOrder("1.3.0", 1).key
    assert WorkersReleaseOrder("1.3.0+metadata", 2).precedence == WorkersReleaseOrder("1.3.0", 1).precedence


@pytest.mark.asyncio
async def test_stale_upgrade_lease_cannot_inspect_or_mutate_provider(monkeypatch) -> None:
    database = SimpleNamespace(get=AsyncMock())

    @asynccontextmanager
    async def context():
        yield database

    hold = AsyncMock(side_effect=PlatformJobCancelled)
    monkeypatch.setattr(cloudflare_enable, "get_db_context", context)
    monkeypatch.setattr(cloudflare_enable, "_hold_installation_lease", hold)
    run = PlatformJobContext(uuid4(), uuid4(), None, "system", "", "Bifrost")
    payload = cloudflare_enable.CloudflareEnablePayload(installation_id=uuid4(), revision=5)
    adapter = AsyncMock()

    with pytest.raises(PlatformJobCancelled):
        await cloudflare_enable._drain_previous_revision(run, payload, adapter, upgrading=True)

    hold.assert_awaited_once_with(database, run, payload.installation_id)
    database.get.assert_not_awaited()
    assert adapter.mock_calls == []


@pytest.mark.asyncio
async def test_enable_reports_unavailable_tunnel_inventory_as_unverified(monkeypatch) -> None:
    monkeypatch.setattr(PlatformJobContext, "report", AsyncMock())
    monkeypatch.setattr(cloudflare_enable, "load_workers_release", object)
    monkeypatch.setattr(cloudflare_enable, "_settle_enable", AsyncMock(side_effect=TunnelUnavailable))
    run = PlatformJobContext(uuid4(), uuid4(), None, "system", "", "Bifrost")
    payload = cloudflare_enable.CloudflareEnablePayload(installation_id=uuid4(), revision=5)

    with pytest.raises(PlatformJobRequiresAction) as action:
        await cloudflare_enable._enable(run, payload, repair_tunnel_ingress=True)

    assert action.value.result == {
        "code": "CF_DEPLOYMENT_UNVERIFIED",
        "details": {
            "resource_class": "unknown",
            "check": "unclassified",
            "observed_category": "unknown",
            "expected_category": "unknown",
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("requires_action", [False, True])
@pytest.mark.parametrize("error", [ConnectionError, RuntimeError, TimeoutError, CancelledError])
async def test_enable_diagnostic_read_failure_preserves_the_verdict(monkeypatch, requires_action, error) -> None:
    original = PlatformJobRequiresAction("Verify Cloudflare Containers Readiness", {"code": "CF_CONTAINERS_UNVERIFIED"})
    result = {"outcome": "enabled"}

    @asynccontextmanager
    async def unavailable():
        if error is TimeoutError:
            await Event().wait()
        raise error("secret in an evidence exception")
        yield

    if error is TimeoutError:
        monkeypatch.setattr(cloudflare_enable, "timeout", lambda _seconds: timeout(0))
    monkeypatch.setattr(PlatformJobContext, "report", AsyncMock())
    monkeypatch.setattr(cloudflare_enable, "load_workers_release", object)
    monkeypatch.setattr(cloudflare_enable, "get_db_context", unavailable)
    monkeypatch.setattr(cloudflare_enable, "_settle_enable", AsyncMock(
        return_value=result, side_effect=original if requires_action else None,
    ))
    run = PlatformJobContext(uuid4(), uuid4(), None, "system", "", "Bifrost")
    payload = cloudflare_enable.CloudflareEnablePayload(installation_id=uuid4(), revision=5)
    marker = {"container_qualification_evidence_error": error.__name__}
    if error is CancelledError:
        with pytest.raises(CancelledError):
            await cloudflare_enable._enable(run, payload)
        return
    if requires_action:
        with pytest.raises(PlatformJobRequiresAction) as failure:
            await cloudflare_enable._enable(run, payload)
        assert failure.value is original
        assert failure.value.result == {"code": "CF_CONTAINERS_UNVERIFIED", **marker}
    else:
        assert await cloudflare_enable._enable(run, payload) == {**result, **marker}
