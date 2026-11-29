"""Reconcile one Container incarnation against the scope and management inventory."""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

import httpx
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError
from sqlalchemy import exists, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from shared.models import (
    ContainerActorObservation,
    ContainerDestroyReason,
    ContainerStartErrorName,
    ContainerStartObservation,
)
from src.core.database import get_db_context
from src.models.orm.cloudflare_capacity import (
    CloudflareCapacityScope,
    CloudflareCredential,
    CloudflareInstallation,
    CloudflareOwnedResource,
    CloudflareWorkerReservation,
)
from src.models.orm.execution_workers import ExecutionWorker, ExecutionWorkerClaim
from src.models.orm.executions import Execution
from src.models.orm.work_dispatches import WorkDispatch
from src.services.worker_pool.cloudflare_admission import cloudflare_claim_allowed
from src.services.worker_pool.cloudflare_containers_auth import request_container_control
from src.services.worker_pool.cloudflare_containers_policy import (
    CONTAINER_ACTOR_SAMPLE_MAX_GAP, CONTAINER_CLOCK_SKEW, CONTAINERS_SCOPE, container_provider_pin,
)
from src.services.worker_pool.cloudflare_containers_rest import ActorObserver, ActorReadback, ContainerStartUnverified, ContainersRest
from src.services.worker_pool.cloudflare_containers_settlement import (
    BOOT_OBSERVATION_MS,
    AbsentContainerStart,
    ClosedContainerStart,
    EnrolledContainerStop,
    VoidContainerStart,
    settle_container_stop,
)
from src.services.worker_pool.cloudflare_credentials import CredentialRef, load_managed_control_key, open_credential
from src.services.worker_pool.cloudflare_provisioning import (
    ObservationPending,
    ResourceIntent,
    ResourceObservation,
    ResourceTarget,
)


logger = logging.getLogger(__name__)
ACTOR_EVIDENCE_WRITE_SECONDS = 1
DESTROY_CORRELATION_WINDOW = timedelta(seconds=30)


class DestroyReceipt(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    requestedAt: int = Field(ge=0, le=253402300799000)
    reason: ContainerDestroyReason
    workCompletedAt: int | None = Field(default=None, ge=0, le=253402300799000)
    acknowledged: bool


class NativeStartReceipt(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    outcome: Literal["returned", "rejected"]
    requestedAt: int = Field(ge=0, le=253402300799000)
    resultAt: int = Field(ge=0, le=253402300799000)
    errorName: ContainerStartErrorName | None
    stoppedWithoutRunning: bool | None = None

    def observation(
        self, reserved: datetime, start_deadline: datetime, now: datetime, image_ready_at: str | None,
    ) -> ContainerStartObservation | None:
        requested = datetime.fromtimestamp(self.requestedAt / 1000, UTC)
        result = datetime.fromtimestamp(self.resultAt / 1000, UTC)
        if (
            not reserved - CONTAINER_CLOCK_SKEW <= requested <= start_deadline + CONTAINER_CLOCK_SKEW
            or not requested <= result <= now + CONTAINER_CLOCK_SKEW
            or (self.outcome == "returned") != (self.errorName is None)
        ):
            return None
        category: Literal["transient", "configuration", "unknown"] | None = None
        if self.errorName in ("TimeoutError", "NetworkError"):
            category = "transient"
        elif self.errorName in ("TypeError", "RangeError", "NotSupportedError", "SecurityError"):
            category = "configuration"
        elif self.errorName is not None:
            category = "unknown"
        delay = None
        if image_ready_at is not None:
            try:
                delay = round((requested - datetime.fromisoformat(image_ready_at)).total_seconds() * 1000)
            except (ValueError, TypeError, OverflowError):
                image_ready_at = None
        evidence: ContainerStartObservation = {
            "requested_at": requested.isoformat(), "result_at": result.isoformat(),
            "outcome": self.outcome, "error_name": self.errorName, "error_category": category,
            "image_ready_at": image_ready_at, "ready_to_request_ms": delay,
        }
        if self.stoppedWithoutRunning is not None:
            evidence["stopped_without_running"] = self.stoppedWithoutRunning
        return evidence


class Receipt(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    status: Literal[
        "allocation-refused", "void", "absent", "closed", "conflict", "invalid", "pending", "observed",
        "reserved", "retired", "receipt-limit", "enrolled-stop",
    ]
    instance: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    uid: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    authorizedAt: int | None = None
    startedAt: int | None = None
    closedAt: int | None = None
    enrolledStopAt: int | None = None
    startDeadline: int | None = None
    voidedAt: int | None = None
    outboundBytes: int | None = None
    meterComplete: Literal[False] | None = None
    # This advisory payload must never invalidate a stop receipt.
    destroy: object = None
    nativeStart: object = None


@dataclass(frozen=True, slots=True)
class ContainerControlBinding:
    application: ResourceObservation
    endpoint: str
    scope_key: SecretStr
    control_key: SecretStr
    pin: dict[str, str | int]
    prepared_image: str

    async def request(
        self, http: httpx.AsyncClient,
        operation: Literal["start", "stop", "void", "observe-start", "close-absent", "close", "retire"],
        **payload: int | str,
    ) -> Receipt:
        if operation in ("start", "stop"):
            payload["observe_start_outcome"] = 1
        response = await request_container_control(
            http, self.endpoint, self.scope_key.get_secret_value(), self.control_key.get_secret_value(),
            operation=operation, pin=self.pin, now_ms=int(datetime.now(UTC).timestamp() * 1000), payload=payload,
        )
        return Receipt.model_validate_json(response)


async def load_container_control(db: AsyncSession, worker_id: UUID) -> ContainerControlBinding:
    row = (await db.execute(select(
        CloudflareWorkerReservation, ExecutionWorker.capacity_resource_uid,
        CloudflareInstallation.account_id, CloudflareCapacityScope,
    ).join(ExecutionWorker, ExecutionWorker.id == CloudflareWorkerReservation.worker_id).join(
        CloudflareInstallation, CloudflareInstallation.id == CloudflareWorkerReservation.installation_id,
    ).join(CloudflareCapacityScope, (
        (CloudflareCapacityScope.installation_id == CloudflareWorkerReservation.installation_id)
        & (CloudflareCapacityScope.scope == CloudflareWorkerReservation.scope)
        & (CloudflareCapacityScope.deployment_revision == CloudflareWorkerReservation.deployment_revision)
    )).where(
        CloudflareWorkerReservation.worker_id == worker_id,
        CloudflareWorkerReservation.scope == CONTAINERS_SCOPE,
    ))).one_or_none()
    if row is None or row.capacity_resource_uid is None:
        raise ObservationPending("Container has no owned control scope")
    reservation, uid, account_id, scope = row
    name = f"bifrost-{reservation.installation_id.hex}-r{reservation.deployment_revision}"
    owned = {resource.kind: resource for resource in await db.scalars(select(CloudflareOwnedResource).where(
        CloudflareOwnedResource.installation_id == reservation.installation_id,
        CloudflareOwnedResource.account_id == account_id,
        CloudflareOwnedResource.scope == CONTAINERS_SCOPE,
        CloudflareOwnedResource.kind.in_(("container_application", "container_image")),
        CloudflareOwnedResource.target_name == name,
        CloudflareOwnedResource.desired_revision == reservation.deployment_revision,
        CloudflareOwnedResource.artifact_digest == reservation.container_release,
        CloudflareOwnedResource.state == "present",
    ))}
    app, image = owned.get("container_application"), owned.get("container_image")
    wire = container_provider_pin(reservation, uid)
    expected_tag = f"registry.cloudflare.com/{account_id}/{name}:release"
    if (
        app is None or not app.provider_id or not app.provider_version
        or image is None or image.provider_id != expected_tag or image.provider_version != wire["image"]
        or wire["credentialVersion"] != scope.bearer_version
    ):
        raise ObservationPending("Container control scope lacks the pinned application and image")
    ref = CredentialRef(reservation.installation_id, account_id, "scope_bearer", CONTAINERS_SCOPE, scope.bearer_version)
    credential = await db.get(CloudflareCredential, (ref.installation_id, ref.purpose, ref.scope, ref.version))
    if credential is None:
        raise ObservationPending("Container control scope credential is unavailable")
    application = ResourceObservation(ResourceIntent(
        ResourceTarget(ref.installation_id, account_id, CONTAINERS_SCOPE, app.kind, name),
        app.effect_id, app.desired_revision, app.artifact_digest,
    ), app.provider_id, app.provider_version)
    return ContainerControlBinding(
        application, scope.endpoint, open_credential(ref, credential),
        SecretStr(await load_managed_control_key(db, reservation, uid)),
        wire, f"{expected_tag.removesuffix(':release')}@{wire['image']}",
    )


def _terminal_cause(observation: ContainerActorObservation) -> Literal["bifrost-destroy", "provider", "unknown"]:
    stopped_at = observation["stopped_at"]
    if stopped_at is None or observation["exit_code"] is None:
        return "unknown"
    if observation["exit_code"] != 137:
        return "provider"
    destroy = observation.get("destroy")
    if destroy is not None and destroy["acknowledged"]:
        try:
            elapsed = datetime.fromisoformat(stopped_at) - datetime.fromisoformat(destroy["requested_at"])
        except (TypeError, ValueError, OverflowError):
            return "unknown"
        if timedelta(0) <= elapsed <= DESTROY_CORRELATION_WINDOW:
            return "bifrost-destroy"
    return "unknown"


async def _record_actor_readback(
    worker_id: UUID, instance_id: str, readback: ActorReadback | DestroyReceipt | NativeStartReceipt,
) -> None:
    # Readbacks remain evidence even when the settlement fence is pending
    # or its transaction rolls back. Never store provider response text.
    async with get_db_context() as db:
        current = await db.get(CloudflareWorkerReservation, worker_id, with_for_update=True)
        if current is None or current.container_envelope is None or current.container_reserved_at is None:
            return
        journal = current.container_envelope
        recorded_instance = journal.get("provider_instance_id")
        if (
            recorded_instance not in (None, instance_id)
            or (current.container_stopped_at is not None and recorded_instance != instance_id)
            or journal.get("provider_observation_instance_id") not in (None, instance_id)
        ):
            return
        previous = journal.get("provider_observation") or {}
        now = await db.scalar(select(func.clock_timestamp()))
        assert now is not None
        stamp = now.isoformat()
        observation: ContainerActorObservation = {
            "first_observed_at": previous.get("first_observed_at"),
            "last_observed_at": previous.get("last_observed_at"),
            "get_count": previous.get("get_count", 0),
            "last_result": previous.get("last_result"),
            "state": previous.get("state"),
            "started_at": previous.get("started_at"),
            "stopped_at": previous.get("stopped_at"),
            "exit_code": previous.get("exit_code"),
        }
        if previous.get("destroy") is not None:
            observation["destroy"] = previous["destroy"]
        if previous.get("native_start") is not None:
            observation["native_start"] = previous["native_start"]
        # A window can only grow from paced exact misses. A read failure or a
        # gap larger than the sampler's maximum interval breaks continuity.
        missing_since = journal.get("placement_missing_since")
        missing_reads = journal.get("placement_missing_reads", 0)
        if isinstance(readback, ActorReadback):
            if readback.result == "missing":
                missing_reads += 1
                last = observation["last_observed_at"]
                if last is None or now - datetime.fromisoformat(last) > CONTAINER_ACTOR_SAMPLE_MAX_GAP:
                    missing_since = None
                missing_since = missing_since or stamp
            else:
                missing_since = None
            observation["first_observed_at"] = observation["first_observed_at"] or stamp
            observation["last_observed_at"] = stamp
            observation["get_count"] += 1
            observation["last_result"] = readback.result
            if readback.result == "present":
                observation.update(state=readback.state, started_at=readback.started_at,
                                   stopped_at=readback.stopped_at, exit_code=readback.exit_code)
        elif isinstance(readback, NativeStartReceipt):
            previous_start = observation.get("native_start")
            if previous_start is not None and readback.stoppedWithoutRunning is None:
                return
            first_ready = previous_start["image_ready_at"] if previous_start else await db.scalar(select(CloudflareOwnedResource.provider_details["first_ready_at"].as_string()).where(
                CloudflareOwnedResource.installation_id == current.installation_id,
                CloudflareOwnedResource.scope == CONTAINERS_SCOPE,
                CloudflareOwnedResource.kind == "container_image",
                CloudflareOwnedResource.target_name == f"bifrost-{current.installation_id.hex}-r{current.deployment_revision}",
                CloudflareOwnedResource.desired_revision == current.deployment_revision,
                CloudflareOwnedResource.artifact_digest == current.container_release,
                CloudflareOwnedResource.provider_version == journal["image_digest"],
            ))
            native = readback.observation(
                current.container_reserved_at, datetime.fromisoformat(journal["start_deadline"]), now, first_ready,
            )
            if native is None:
                return
            if previous_start is not None:
                if any(previous_start[key] != native[key] for key in ("outcome", "requested_at", "result_at", "error_name")):
                    return
                if previous_start.get("stopped_without_running") is False:
                    native["stopped_without_running"] = False
                if native == previous_start:
                    return
            observation["native_start"] = native
        elif "destroy" not in observation or not observation["destroy"]["acknowledged"]:
            requested = datetime.fromtimestamp(readback.requestedAt / 1000, UTC)
            if not current.container_reserved_at - CONTAINER_CLOCK_SKEW <= requested <= now + CONTAINER_CLOCK_SKEW:
                return
            completed = (
                datetime.fromtimestamp(readback.workCompletedAt / 1000, UTC)
                if readback.workCompletedAt is not None else None
            )
            if completed is not None and not current.container_reserved_at <= completed <= requested + CONTAINER_CLOCK_SKEW:
                completed = None
            observation["destroy"] = {
                "requested_at": requested.isoformat(), "reason": readback.reason,
                "work_completed_at": completed.isoformat() if completed is not None else None,
                "acknowledged": readback.acknowledged,
            }
        if observation["stopped_at"] is not None:
            observation["terminal_cause"] = _terminal_cause(observation)
        current.container_envelope = {
            **journal, "provider_observation_instance_id": instance_id, "provider_observation": observation,
            "placement_missing_since": missing_since, "placement_missing_reads": missing_reads,
        }


async def _persist_actor_evidence(
    worker_id: UUID, instance_id: str, observation: ActorReadback | DestroyReceipt | NativeStartReceipt,
) -> None:
    try:
        async with asyncio.timeout(ACTOR_EVIDENCE_WRITE_SECONDS):
            await _record_actor_readback(worker_id, instance_id, observation)
    except (SQLAlchemyError, OSError) as exc:
        logger.warning("Could not retain Container actor evidence (%s)", type(exc).__name__)


async def record_native_start(worker_id: UUID, instance_id: str, payload: object) -> None:
    if payload is None:
        return
    try:
        receipt = NativeStartReceipt.model_validate(payload)
    except ValidationError:
        return
    await _persist_actor_evidence(worker_id, instance_id, receipt)


@asynccontextmanager
async def _capture_actor_readback(worker_id: UUID, instance_id: str) -> AsyncIterator[ActorObserver]:
    """Collect inside the caller's locks and persist after its transaction exits."""
    observations: list[ActorReadback] = []
    try:
        yield observations.append
    finally:
        for readback in observations:
            await _persist_actor_evidence(worker_id, instance_id, readback)


async def _completed_container_work(worker_id: UUID, execution_id: str) -> datetime | None:
    try:
        subject_id = UUID(execution_id)
    except ValueError:
        return None
    try:
        async with asyncio.timeout(ACTOR_EVIDENCE_WRITE_SECONDS), get_db_context() as db:
            return await db.scalar(select(Execution.completed_at).where(
                Execution.id == subject_id,
                Execution.completed_at.is_not(None),
                exists().where(ExecutionWorkerClaim.worker_id == worker_id, ExecutionWorkerClaim.subject_id == subject_id),
            ))
    except (SQLAlchemyError, OSError) as exc:
        logger.warning("Could not read Container workflow completion (%s)", type(exc).__name__)
        return None


async def observe_qualifying_container(
    adapter: ContainersRest, management: SecretStr, worker_id: UUID, instance_id: str,
) -> None:
    """Record an exact read before qualification waits long enough to lose the actor."""
    async with get_db_context() as db:
        binding = await load_container_control(db, worker_id)

    async with _capture_actor_readback(worker_id, instance_id) as observe:
        await adapter.observe_actor(
            management, binding.application, instance_id=instance_id,
            image=binding.prepared_image, observer=observe,
        )


async def record_retired_canary_late_destroy(http: httpx.AsyncClient, worker_id: UUID) -> None:
    """Read the exact retired actor's late-destroy receipt as diagnostic evidence."""
    try:
        async with asyncio.timeout(2):
            async with get_db_context() as db:
                binding = await load_container_control(db, worker_id)
                pin = await db.get(CloudflareWorkerReservation, worker_id)
                expected = (pin.container_envelope or {}).get("provider_instance_id") if pin else None
            if expected is None:
                return
            response = await binding.request(http, "stop", reason="canary-retired")
            if response.instance == expected and response.status == "pending" and response.destroy is not None:
                destroy = DestroyReceipt.model_validate(response.destroy)
                if destroy.reason == "late-placement":
                    await _persist_actor_evidence(worker_id, expected, destroy)
    except Exception as exc:
        logger.warning("Could not read retired Container destroy receipt (%s)", type(exc).__name__)


async def reconcile_container_stop(
    http: httpx.AsyncClient, adapter: ContainersRest, management: SecretStr, worker_id: UUID,
    *, refusal: Receipt | None = None, disabling: bool = False,
) -> bool:
    """Return true only once Bifrost settlement and registry retirement agree."""
    async with get_db_context() as db:
        binding = await load_container_control(db, worker_id)
        pin = await db.get(CloudflareWorkerReservation, worker_id)
        assert pin is not None and pin.container_reserved_at is not None and pin.container_envelope is not None
        worker = await db.get(ExecutionWorker, worker_id)
        if worker is None:
            raise ObservationPending("Container incarnation is missing")
        if worker.capacity_resource_deleted_at is not None:
            return True
        envelope = dict(pin.container_envelope)
        start = pin.container_reserved_at
        enrolled = worker.remote_hello_sequence > 0
        canary, completed = pin.canary_job_id is not None, pin.canary_ack_at

    uid = str(binding.pin["uid"])

    deadline = binding.pin["startDeadline"]
    hard_deadline = binding.pin["deadline"]
    assert isinstance(deadline, int) and isinstance(hard_deadline, int)
    closed_at = envelope.get("registry_closed_at")
    if closed_at is None:
        execution_id = envelope.get("execution_id")
        if not canary and isinstance(execution_id, str):
            completed = await _completed_container_work(worker_id, execution_id)
        reason: ContainerDestroyReason
        if int(datetime.now(UTC).timestamp() * 1000) >= hard_deadline:
            reason = "deadline"
        elif disabling:
            reason = "disable"
        elif canary:
            reason = "canary-retired"
        else:
            reason = "workflow-complete" if completed is not None else "drain"
        payload: dict[str, int | str] = {"reason": reason}
        if completed is not None:
            payload["work_completed_at"] = int(completed.timestamp() * 1000)
        stopped = await binding.request(http, "stop", **payload)
        if stopped.instance is None or stopped.status not in ("conflict", "pending"):
            raise ObservationPending("Container stop has no exact actor receipt")
        instance = stopped.instance
        await record_native_start(worker_id, instance, stopped.nativeStart)
        if stopped.destroy is not None:
            try:
                destroy = DestroyReceipt.model_validate(stopped.destroy)
            except ValidationError:
                pass
            else:
                if destroy.workCompletedAt is None and completed is not None:
                    destroy.workCompletedAt = int(completed.timestamp() * 1000)
                await _persist_actor_evidence(worker_id, instance, destroy)
        void = refusal if refusal is not None else await binding.request(http, "void")
        if void.status in ("void", "allocation-refused"):
            if void.uid != uid or void.instance != instance or void.startDeadline != deadline or void.voidedAt is None:
                raise ObservationPending("Container void does not match its reservation")
            closure: ClosedContainerStart | VoidContainerStart | AbsentContainerStart | EnrolledContainerStop = VoidContainerStart(
                binding.application, worker_id, uid, instance, deadline, void.voidedAt,
                allocation_refused=void.status == "allocation-refused",
            )
        else:
            fence = await binding.request(http, "close")
            if fence.status == "pending" or (enrolled and fence.status == "absent"):
                async with _capture_actor_readback(worker_id, instance) as observe:
                    placement = await adapter.observe_instance_outcome(
                        management, binding.application, instance_id=instance, image=binding.prepared_image,
                        not_before=start, observer=observe,
                    )
                if placement is None or placement.started_at is None or fence.status == "absent":
                    now_ms = int(datetime.now(UTC).timestamp() * 1000)
                    if enrolled:
                        if now_ms >= hard_deadline:
                            await binding.request(http, "close", enrolled_stop_at=now_ms)
                        return False
                    if now_ms < deadline + BOOT_OBSERVATION_MS:
                        return False
                    async with get_db_context() as db:
                        current = await db.get(ExecutionWorker, worker_id, with_for_update=True)
                        if current is None or current.remote_hello_sequence:
                            return False
                        # Close enrollment before the irreversible scope call.
                        # The ledger and registry still hold the reservation.
                        current.state = "retired"
                    # The active start ticket and the post-boot inventory read
                    # must agree on no start before this fence can close as absent.
                    await binding.request(http, "close-absent", observed_absent_at=now_ms)
                else:
                    observed = await binding.request(
                        http, "observe-start", started_at=int(placement.started_at.timestamp() * 1000),
                    )
                    if observed.status == "observed":
                        await binding.request(http, "close")
                # Reserve the next paced read on the next pass. The registry
                # retains its closed fence across controller or API restarts.
                return False
            if fence.status not in ("absent", "closed", "enrolled-stop"):
                return False
            if fence.instance != instance or fence.authorizedAt is None or fence.closedAt is None:
                raise ObservationPending("Container closure differs from its actor fence")
            closed_at = fence.closedAt
            if fence.status in ("absent", "enrolled-stop"):
                if fence.uid != uid or fence.startDeadline != deadline:
                    raise ObservationPending("Absent Container receipt differs from its start fence")
                if fence.status == "enrolled-stop":
                    if fence.enrolledStopAt is None:
                        raise ObservationPending("Enrolled Container closure lacks its independent stop observation")
                    closure = EnrolledContainerStop(
                        binding.application, worker_id, uid, instance, binding.prepared_image,
                        fence.authorizedAt, fence.enrolledStopAt,
                    )
                else:
                    closure = AbsentContainerStart(
                        binding.application, worker_id, uid, instance, deadline, fence.authorizedAt, closed_at,
                        binding.prepared_image,
                    )
            else:
                if fence.startedAt is None:
                    raise ObservationPending("Closed Container fence lacks the observed start")
                closure = ClosedContainerStart(
                    binding.application, worker_id, uid, instance, binding.prepared_image,
                    datetime.fromtimestamp(fence.authorizedAt / 1000, UTC),
                    datetime.fromtimestamp(fence.startedAt / 1000, UTC),
                )

        if isinstance(closure, (ClosedContainerStart, EnrolledContainerStop)):
            async with get_db_context() as db:
                updated = await db.get(CloudflareWorkerReservation, worker_id, with_for_update=True)
                assert updated is not None and updated.container_envelope is not None
                if updated.container_stopped_at is None:
                    existing_instance = updated.container_envelope.get("provider_instance_id")
                    existing_image = updated.container_envelope.get("prepared_image")
                    if existing_instance not in (None, instance) or existing_image not in (None, binding.prepared_image):
                        raise ObservationPending("Container placement differs from its recorded actor")
                    updated.container_envelope = {
                        **updated.container_envelope, "provider_instance_id": instance, "prepared_image": binding.prepared_image,
                    }
        missing_start = False
        async with _capture_actor_readback(worker_id, instance) as observe, get_db_context() as db:
            try:
                await settle_container_stop(db, adapter, token=management, closure=closure, observer=observe)
            except ContainerStartUnverified:
                # A previously observed fence can outlive the provider's
                # placement record. Confirm a stopped enrolled actor after
                # its hard deadline without claiming an unstarted placement.
                if not enrolled:
                    raise
                missing_start = True
            else:
                if closed_at is not None:
                    updated = await db.get(CloudflareWorkerReservation, worker_id)
                    assert updated is not None and updated.container_envelope is not None
                    updated.container_envelope = {**updated.container_envelope, "registry_closed_at": closed_at}
        if missing_start:
            now_ms = int(datetime.now(UTC).timestamp() * 1000)
            if now_ms >= hard_deadline:
                await binding.request(http, "close", enrolled_stop_at=now_ms)
            return False
    if closed_at is not None:
        receipt = await binding.request(http, "retire", closed_at=closed_at)
        if receipt.status != "retired":
            return False
        async with get_db_context() as db:
            worker = await db.get(ExecutionWorker, worker_id, with_for_update=True)
            if worker is None or worker.capacity_resource_uid != uid:
                raise ObservationPending("Registry retirement differs from the settled Container")
            worker.capacity_resource_deleted_at = await db.scalar(select(func.clock_timestamp()))
    return True


async def start_container(http: httpx.AsyncClient, worker_id: UUID) -> Receipt | None:
    """Send the launch only while the ordinary reservation can still claim its dispatch."""
    async with get_db_context() as db:
        if not await cloudflare_claim_allowed(db, worker_id):
            return None
        worker = await db.get(ExecutionWorker, worker_id, with_for_update=True)
        if worker is None or worker.state not in ("reserved", "starting") or worker.reserved_for_dispatch_id is None:
            return None
        dispatch = await db.get(WorkDispatch, worker.reserved_for_dispatch_id)
        if dispatch is None or dispatch.assigned_worker_id is not None:
            return None
        binding = await load_container_control(db, worker_id)
        now = await db.scalar(select(func.clock_timestamp()))
        assert now is not None and isinstance(binding.pin["startDeadline"], int)
        if int(now.timestamp() * 1000) >= binding.pin["startDeadline"]:
            return None
        worker.state = "starting"
        # The guest cannot enroll before the worker is starting. Commit that
        # durable fence before sending the idempotent incarnation request.
    async with get_db_context() as db:
        if not await cloudflare_claim_allowed(db, worker_id):
            return None
        receipt = await binding.request(http, "start")
    if receipt.instance is None:
        raise ObservationPending("Cloudflare Container start lacks its actor identity")
    await record_native_start(worker_id, receipt.instance, receipt.nativeStart)
    return receipt
