"""Plan and reserve a tenant-pinned Linux overflow incarnation."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Literal
from uuid import UUID, uuid4

from pydantic import ValidationError
from shared.models import CloudflareCapacityPolicy, ContainerCanaryRetryReason
from shared.version import get_version
from sqlalchemy import String, case, cast, exists, func, literal, or_, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from src.models.contracts.cloudflare_approval import (
    LINUX_REVIEW_VERSION as LINUX_REVIEW_VERSION,
    LinuxReview as LinuxReview,
    linux_review_digest as linux_review_digest,
)
from src.models.enums import ExecutionStatus
from src.models.orm.cloudflare_approvals import CloudflareApproval
from src.models.orm.cloudflare_capacity import (
    CloudflareCapacityScope,
    CloudflareInstallation,
    CloudflareWorkerReservation,
)
from src.models.orm.execution_workers import ExecutionWorker
from src.models.orm.executions import Execution
from src.models.orm.file_index import FileIndex, SolutionFileIndex
from src.models.orm.platform_jobs import PlatformJob
from src.models.orm.solutions import Solution
from src.models.orm.work_dispatches import WorkDispatch
from src.models.orm.workflows import Workflow
from src.services.worker_pool.claims import CAPACITY_LOCK
from src.services.worker_pool.cloudflare_admission import (
    PrimaryPool,
    read_managed_worker_occupancy,
    workers_release_matches,
)
from src.services.worker_pool.cloudflare_containers_egress import (
    EGRESS_PROOF_MAX_AGE,
    PENDING_QUALIFICATION_KEY,
    VerifiedEgress,
    current_container_application,
    record_egress_refresh_failure,
)
from src.services.worker_pool.cloudflare_containers_policy import (
    CANARY_DEADLINE_SECONDS,
    CONTAINER_ACTOR_MISSING_WINDOW,
    CONTAINER_CANARY_RETIRE_SECONDS,
    CONTAINER_CLOCK_SKEW,
    CONTAINERS_CLEANUP_PENDING,
    CONTAINERS_QUALIFICATION_DEFERRED,
    CONTAINERS_SCOPE,
    ContainersPolicy,
    container_account_usage,
    container_canaries_used,
    container_deadline_sql,
    container_envelope,
    container_reserve_cost,
    container_reserve_seconds,
    fleet_envelope,
    overdue_container_reservations,
)
from src.services.worker_pool.cloudflare_containers_release import (
    VerifiedContainerRelease,
)
from src.services.worker_pool.cloudflare_slots import (
    WorkflowSlotAdmission,
    read_workflow_slot_admission,
    tenant_key,
)
from src.services.worker_pool.cloudflare_spend import (
    cloudflare_estimated_usage,
    usage_period,
)
from src.services.worker_pool.eligibility import cloudflare_dispatch_sql
from src.services.worker_pool.sizing import LIVE_STATES
from src.worker.remote.protocol import (
    CLOUDFLARE_WORKFLOW_HANDLER,
    LINUX_RUNTIME_PROFILE,
    new_nonce,
)

QUALIFICATION_CANARY_TENANT = "qualification-canary"
CONTAINERS_PLACEMENT_COOLDOWN = timedelta(minutes=1)

def eligible_linux_review(
    *, dispatch: WorkDispatch, execution: Execution, workflow: Workflow,
    approval: CloudflareApproval, installation: CloudflareInstallation, policy: ContainersPolicy,
    release: VerifiedContainerRelease,
) -> LinuxReview | None:
    """Require a current reviewed closure in the exact execution tenant."""
    if (
        dispatch.execution_lane != "normal" or execution.execution_lane != "normal"
        or (dispatch.handler, dispatch.handler_version) != CLOUDFLARE_WORKFLOW_HANDLER
        or dispatch.cloudflare_revision is not None
        or dispatch.subject_id != execution.id or execution.workflow_id != workflow.id
        or workflow.type != "workflow" or not workflow.is_active or workflow.execution_lane == "fast_path"
        or dispatch.payload.get("script_name") or dispatch.payload.get("artifact_workspace_id") is not None
        or dispatch.message.get("code") is not None
        or approval.policy_version != LINUX_REVIEW_VERSION or not approval.is_current
        or approval.workflow_id != workflow.id
        or (workflow.organization_id is not None and workflow.organization_id != execution.organization_id)
        or approval.organization_id != workflow.organization_id
        or approval.revision != linux_review_digest(workflow.id, workflow.organization_id, approval.declaration)
    ):
        return None
    try:
        review = LinuxReview.model_validate(approval.declaration)
    except ValidationError:
        return None
    if (
        not review.matches_release(release)
        or review.installation_id != installation.id
        or review.consent_version != installation.consent_version
        or review.worker_ingress_origin != installation.worker_ingress_origin
        or (review.path, review.function_name) != (workflow.path, workflow.function_name)
        or review.path not in review.source_pins
        or dispatch.memory_request_bytes > review.memory_bytes
        or review.timeout_seconds != workflow.timeout_seconds
        or (workflow.memory_request_mib or 0) * 2**20 != review.memory_bytes
        or review.timeout_seconds + policy.idle_seconds >= policy.lifetime_seconds
        or (review.ingress_bytes, review.outbound_bytes) != (policy.ingress_bytes, policy.outbound_bytes)
        or (review.solution.install_id if review.solution else None) != workflow.solution_id
    ):
        return None
    return review


def linux_source_current_sql() -> ColumnElement[bool]:
    """Check the review's indexed closure and Solution generation in the candidate query."""
    declaration = CloudflareApproval.declaration
    source = declaration["source_pins"]
    pins = func.jsonb_each_text(case(
        (func.jsonb_typeof(source) == "object", source), else_=literal({}, type_=JSONB),
    )).table_valued("key", "value")
    loose = exists(select(FileIndex.path).where(
        FileIndex.path == pins.c.key, FileIndex.content_hash == pins.c.value,
    ).correlate(pins))
    installed = exists(select(SolutionFileIndex.path).where(
        SolutionFileIndex.solution_id == Workflow.solution_id,
        SolutionFileIndex.path == pins.c.key, SolutionFileIndex.content_hash == pins.c.value,
    ).correlate(pins, Workflow))
    solution = declaration["solution"]
    current_solution = exists(select(Solution.id).where(
        Solution.id == Workflow.solution_id, Solution.status == "active",
        Solution.organization_id.is_not_distinct_from(Workflow.organization_id),
        ~Solution.allow_outbound_access,
        cast(Solution.runtime_source_generation, String) == solution["source_generation"].as_string(),
        Solution.version.is_not_distinct_from(solution["version"].as_string()),
    ).correlate(Workflow, CloudflareApproval))
    mismatched = exists(select(pins.c.key).where(or_(
        (Workflow.solution_id.is_(None) & ~loose),
        (Workflow.solution_id.is_not(None) & ~installed),
    )).correlate(Workflow, CloudflareApproval))
    return ~mismatched & (Workflow.solution_id.is_(None) | current_solution)


def primary_has_no_fit(
    primary: PrimaryPool, workers: list[ExecutionWorker], now: datetime, requested_bytes: int,
) -> bool:
    if not primary.saturated(workers, now):
        return False
    for worker in workers:
        if (
            worker.form != primary.form or worker.capacity_scope != primary.scope
            or worker.execution_lane != "normal"
        ):
            continue
        budget = worker.memory_budget_bytes
        if worker.state in ("starting", "reserved") or (worker.state == "ready" and budget is None):
            return False
        if (
            worker.state == "ready" and not worker.memory_pressured
            and CLOUDFLARE_WORKFLOW_HANDLER[0] in worker.supported_handlers
            and budget is not None and budget - worker.memory_reserved_bytes >= requested_bytes
        ):
            return False
    return True


@dataclass(frozen=True, slots=True)
class ContainerAdmissionRefused:
    code: Literal[
        "CF_CONTAINERS_CLEANUP_PENDING", "CF_CONTAINERS_COOLDOWN", "CF_CONTAINERS_INSTANCE_BUDGET_EXHAUSTED",
        "CF_CONTAINERS_QUALIFICATION_DEFERRED",
    ] = CONTAINERS_CLEANUP_PENDING
    retry_at: datetime | None = None


def container_dispatch_allowed(worker_id: UUID) -> ColumnElement[bool]:
    """Only the pinned, still-approved dispatch can enter a managed guest."""
    pin = CloudflareWorkerReservation
    installation = CloudflareInstallation
    return select(pin.worker_id).join(installation, installation.id == pin.installation_id).join(
        Execution, Execution.id == WorkDispatch.subject_id,
    ).join(Workflow, Workflow.id == Execution.workflow_id).join(
        CloudflareApproval, CloudflareApproval.revision == pin.container_envelope["approval"].as_string(),
    ).where(
        pin.worker_id == worker_id, pin.scope == CONTAINERS_SCOPE, pin.canary_job_id.is_(None),
        pin.container_stopped_at.is_(None), container_deadline_sql() > func.clock_timestamp(),
        pin.container_envelope["execution_id"].as_string() == cast(Execution.id, String),
        pin.container_tenant == func.coalesce(cast(Execution.organization_id, String), tenant_key(None)),
        installation.retired_at.is_(None), installation.desired_state == "enabled",
        installation.desired_revision == installation.admitted_revision,
        pin.deployment_revision == installation.admitted_revision,
        pin.container_release == installation.containers_release_digest,
        workers_release_matches(), CloudflareApproval.workflow_id == Workflow.id, CloudflareApproval.is_current,
        CloudflareApproval.policy_version == LINUX_REVIEW_VERSION,
        Workflow.is_active, CloudflareApproval.organization_id.is_not_distinct_from(Workflow.organization_id),
        or_(Workflow.organization_id.is_(None), Workflow.organization_id == Execution.organization_id),
        WorkDispatch.handler == CLOUDFLARE_WORKFLOW_HANDLER[0],
        WorkDispatch.handler_version == CLOUDFLARE_WORKFLOW_HANDLER[1], linux_source_current_sql(),
    ).correlate(WorkDispatch).exists()


@dataclass(frozen=True, slots=True)
class _ContainerCapacity:
    installation: CloudflareInstallation
    scope: CloudflareCapacityScope
    limits: ContainersPolicy
    monthly_limit: Decimal
    now: datetime
    workers: list[ExecutionWorker]
    seats: WorkflowSlotAdmission
    container_tenants: frozenset[str | None]
    live_containers: int
    shared_seats_remaining: int | None


async def _container_scope_cooldown(
    db: AsyncSession, capacity: _ContainerCapacity,
) -> ContainerAdmissionRefused | None:
    """Back off the scope after an ambiguous capacity refusal or placement failure."""
    pin = CloudflareWorkerReservation
    worker = ExecutionWorker
    scope = (
        pin.installation_id == capacity.installation.id, pin.scope == CONTAINERS_SCOPE,
        pin.deployment_revision == capacity.scope.deployment_revision,
        pin.container_reserved_at.is_not(None), pin.canary_job_id.is_(None),
    )
    closed_at = await db.scalar(select(pin.container_stopped_at).where(
        *scope, pin.container_stopped_at.is_not(None),
        or_(
            pin.container_envelope["settled_absent"].as_boolean().is_(True),
            pin.container_envelope["allocation_refused"].as_boolean().is_(True),
        ),
    ).order_by(pin.container_stopped_at.desc()).limit(1))
    if closed_at is None:
        return None
    retry_at = closed_at + CONTAINERS_PLACEMENT_COOLDOWN
    if capacity.now < retry_at:
        return ContainerAdmissionRefused("CF_CONTAINERS_COOLDOWN", retry_at)
    enrolled = await db.scalar(select(
        func.bool_or(worker.remote_hello_sequence > 0),
    ).select_from(pin).join(worker, worker.id == pin.worker_id).where(
        *scope, pin.container_reserved_at > closed_at, pin.container_stopped_at.is_(None),
    ))
    if enrolled is False:
        return ContainerAdmissionRefused("CF_CONTAINERS_COOLDOWN")
    return None


async def _lock_container_capacity(
    db: AsyncSession, installation_id: UUID, release: VerifiedContainerRelease,
    *, canary: bool = False, qualification: bool = False,
) -> _ContainerCapacity | ContainerAdmissionRefused | None:
    await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:key))"), {"key": CAPACITY_LOCK})
    installation = await db.get(
        CloudflareInstallation, installation_id, with_for_update={"key_share": True}, populate_existing=True,
    )
    if (
        installation is None or installation.retired_at is not None
        or installation.desired_state != "enabled" or installation.control_root_version is None
    ):
        return None
    revision = installation.desired_revision
    try:
        containers = ContainersPolicy.model_validate(installation.containers_policy)
        policy = CloudflareCapacityPolicy.model_validate(installation.policy["limits"])
        workers_envelope = Decimal(installation.policy["fleet_envelope_usd"])
    except (ValidationError, KeyError, ArithmeticError, TypeError):
        return None
    if not containers.enabled:
        return None
    scope = await db.get(CloudflareCapacityScope, (installation.id, CONTAINERS_SCOPE, revision))
    if scope is None:
        return None
    now = await db.scalar(select(func.clock_timestamp()))
    assert now is not None
    if await db.scalar(overdue_container_reservations(installation.account_id, now).limit(1)) is not None:
        return ContainerAdmissionRefused()
    if canary:
        start, end = usage_period(now)
        used = await db.scalar(container_canaries_used(installation.account_id, start, end))
        if (used or 0) >= containers.monthly_qualification_canaries:
            return ContainerAdmissionRefused(CONTAINERS_QUALIFICATION_DEFERRED, end)
    if not qualification:
        used = await db.scalar(select(container_account_usage(now, instance_seconds=True, account_id=installation.account_id)))
        if used is None:
            return None
        if Decimal(used) >= containers.monthly_instance_hours * 3600:
            return ContainerAdmissionRefused("CF_CONTAINERS_INSTANCE_BUDGET_EXHAUSTED", usage_period(now)[1])
    # A month can contain 31 days. The current account balance is checked
    # separately, including a reservation that crosses the next boundary.
    if workers_envelope + fleet_envelope(containers, release.manifest.rates, 31 * 86400) > policy.monthly_limit_usd:
        return None
    pin = CloudflareWorkerReservation
    live = (await db.scalars(select(pin.container_tenant).where(
        pin.installation_id == installation_id, pin.container_reserved_at.is_not(None), pin.container_stopped_at.is_(None),
    ))).all()
    if len(live) >= containers.installation_instances:
        return None
    workers = list(await db.scalars(select(ExecutionWorker).where(ExecutionWorker.state.in_(LIVE_STATES))))
    shared_seats_remaining = None
    occupancy = await read_managed_worker_occupancy(db, workers, admitting_installation_id=installation_id)
    if occupancy.shared_cap is not None:
        shared_seats_remaining = occupancy.shared_cap - occupancy.shared_count
        if shared_seats_remaining <= 0:
            return None
    seats = await read_workflow_slot_admission(db, installation_id, policy.workers)
    if seats.full:
        return None
    return _ContainerCapacity(
        installation, scope, containers, policy.monthly_limit_usd, now, workers, seats, frozenset(live), len(live),
        shared_seats_remaining,
    )


def _container_queue(capacity: _ContainerCapacity, release: VerifiedContainerRelease):
    installation, limits, seats = capacity.installation, capacity.limits, capacity.seats
    covered = {row.reserved_for_dispatch_id for row in capacity.workers if row.reserved_for_dispatch_id is not None}
    blocked_tenants = seats.blocked_tenants | capacity.container_tenants
    declaration = CloudflareApproval.declaration
    return select(WorkDispatch, Execution, Workflow, CloudflareApproval).join(
        Execution, Execution.id == WorkDispatch.subject_id,
    ).join(Workflow, Workflow.id == Execution.workflow_id).join(
        CloudflareApproval, CloudflareApproval.workflow_id == Workflow.id,
    ).where(
        Execution.status == ExecutionStatus.PENDING, WorkDispatch.assigned_worker_id.is_(None),
        WorkDispatch.id.not_in(covered), WorkDispatch.created_at <= capacity.now - timedelta(seconds=limits.queue_wait_seconds),
        WorkDispatch.execution_lane == "normal", Execution.execution_lane == "normal",
        WorkDispatch.handler == CLOUDFLARE_WORKFLOW_HANDLER[0],
        WorkDispatch.handler_version == CLOUDFLARE_WORKFLOW_HANDLER[1],
        WorkDispatch.cloudflare_revision.is_(None),
        Workflow.is_active, Workflow.type == "workflow", Workflow.execution_lane != "fast_path",
        or_(Workflow.organization_id.is_(None), Workflow.organization_id == Execution.organization_id),
        CloudflareApproval.organization_id.is_not_distinct_from(Workflow.organization_id),
        func.coalesce(cast(Execution.organization_id, String), tenant_key(None)).not_in(blocked_tenants),
        CloudflareApproval.is_current, CloudflareApproval.policy_version == LINUX_REVIEW_VERSION,
        declaration["release_digest"].as_string() == release.digest,
        declaration["installation_id"].as_string() == str(installation.id),
        declaration["worker_ingress_origin"].as_string() == installation.worker_ingress_origin,
        linux_source_current_sql(),
    ).order_by(WorkDispatch.created_at, WorkDispatch.id).limit(1000)


async def reserve_container(
    db: AsyncSession, *, installation_id: UUID, controller_id: UUID,
    primary: PrimaryPool, release: VerifiedContainerRelease, verified_egress: VerifiedEgress | None,
) -> CloudflareWorkerReservation | ContainerAdmissionRefused | None:
    """Reserve overflow only against a fresh proof for the admitted revision."""
    if not isinstance(verified_egress, VerifiedEgress):
        return None
    capacity = await _lock_container_capacity(db, installation_id, release)
    if not isinstance(capacity, _ContainerCapacity):
        return capacity
    installation, containers, now, workers, seats = (
        capacity.installation, capacity.limits, capacity.now, capacity.workers, capacity.seats,
    )
    revision = capacity.scope.deployment_revision
    if (
        installation.admitted_revision != revision or installation.containers_ready_revision != revision
        or installation.containers_release_digest != release.digest
        or (verified_egress.installation_id, verified_egress.revision, verified_egress.release_digest, verified_egress.origin)
        != (installation_id, revision, release.digest, installation.worker_ingress_origin)
        or not now - EGRESS_PROOF_MAX_AGE <= verified_egress.observed_at <= now
        or await db.scalar(select(workers_release_matches()).where(CloudflareInstallation.id == installation_id)) is not True
    ):
        return None
    application = (await db.execute(current_container_application(installation, revision, release.digest))).one_or_none()
    if application != (verified_egress.provider_id, verified_egress.provider_version):
        return None
    cooldown = await _container_scope_cooldown(db, capacity)
    if cooldown is not None:
        return cooldown
    linux_workers = [worker for worker in workers if worker.runtime_profile == LINUX_RUNTIME_PROFILE]
    demand: list[tuple[WorkDispatch, Execution, CloudflareApproval]] = []
    for dispatch, execution, workflow, approval in (await db.execute(_container_queue(capacity, release))).tuples():
        if (
            primary_has_no_fit(primary, linux_workers, now, dispatch.memory_request_bytes)
            and eligible_linux_review(
                dispatch=dispatch, execution=execution, workflow=workflow, approval=approval,
                installation=installation, policy=containers, release=release,
            ) is not None
        ):
            demand.append((dispatch, execution, approval))
            if len(demand) == containers.queue_depth:
                break
    if len(demand) < containers.queue_depth:
        return None
    dispatch, execution, approval = demand[0]
    if seats.occupied.total() == seats.policy.installation_slots - 1:
        older_workers = await db.scalars(select(WorkDispatch.memory_request_bytes).join(
            Execution, Execution.id == WorkDispatch.subject_id,
        ).where(
            cloudflare_dispatch_sql(), WorkDispatch.assigned_worker_id.is_(None),
            Execution.status == ExecutionStatus.PENDING,
            Execution.organization_id.is_distinct_from(execution.organization_id),
            func.coalesce(cast(Execution.organization_id, String), tenant_key(None)).not_in(seats.blocked_tenants),
            (WorkDispatch.created_at < dispatch.created_at)
            | ((WorkDispatch.created_at == dispatch.created_at) & (WorkDispatch.id < dispatch.id)),
        ))
        if any(primary_has_no_fit(primary, linux_workers, now, size) for size in older_workers):
            return None
    # The primary can claim during planning. Lock the selected dispatch before
    # creating the reservation and decline if a claimant already consumed it.
    if await db.scalar(select(WorkDispatch.id).where(
        WorkDispatch.id == dispatch.id, WorkDispatch.assigned_worker_id.is_(None),
    ).with_for_update(skip_locked=True)) is None:
        return None
    return await _create_container_reservation(
        db, capacity, release, controller_id=controller_id, tenant=tenant_key(execution.organization_id),
        dispatch_id=dispatch.id, execution_id=execution.id, approval=approval.revision,
    )


def container_canary_replacement_reason(
    pin: CloudflareWorkerReservation, worker: ExecutionWorker,
) -> ContainerCanaryRetryReason | None:
    envelope = pin.container_envelope or {}
    actor = envelope.get("provider_instance_id")
    if (
        worker.state != "retired" or worker.capacity_resource_deleted_at is None
        or worker.remote_hello_sequence != 0 or worker.remote_session_generation != 0
        or pin.container_stopped_at is None or envelope.get("settled_absent") is not True
        or type(envelope.get("registry_closed_at")) is not int
        or pin.canary_ack_at is not None or pin.canary_sdk_generation is not None
        or envelope.get("observed_started_at") is not None or envelope.get("provider_terminal_state") is not None
        or actor is None or actor != envelope.get("provider_observation_instance_id")
    ):
        return None
    observation = envelope.get("provider_observation") or {}
    native = observation.get("native_start") or {}
    if (
        observation.get("last_result") != "missing" or observation.get("get_count", 0) == 0
        or observation["get_count"] != envelope.get("placement_missing_reads")
        or observation.get("state") is not None or observation.get("started_at") is not None
        or native.get("stopped_without_running") is not True or observation.get("destroy") is not None
    ):
        return None
    if native.get("outcome") == "rejected" and native.get("error_category") == "transient":
        return "transient-native-rejection"
    if native.get("outcome") != "returned" or envelope.get("placement_missing_since") is None:
        return None
    missing_since = max(datetime.fromisoformat(envelope["placement_missing_since"]), datetime.fromisoformat(native["result_at"]))
    if datetime.fromisoformat(observation["last_observed_at"]) - missing_since >= CONTAINER_ACTOR_MISSING_WINDOW:
        return "placement-never-visible"
    return None


async def reserve_container_canary(
    db: AsyncSession, *, installation_id: UUID, controller_id: UUID, release: VerifiedContainerRelease,
    job_id: UUID, lease_token: UUID, refresh_primary: PrimaryPool | None = None, replacement_for: UUID | None = None,
) -> CloudflareWorkerReservation | ContainerAdmissionRefused | timedelta | None:
    """Book a synthetic launch, or return the remaining replacement fence time."""
    job_revision = await db.scalar(select(PlatformJob.payload["revision"].as_integer()).where(
        PlatformJob.id == job_id, PlatformJob.lease_token == lease_token,
        PlatformJob.resource_type == "cloudflare_installation", PlatformJob.resource_id == str(installation_id),
        PlatformJob.job_type.in_(("capacity.cloudflare_enable", "capacity.cloudflare_reconcile")),
        PlatformJob.status == "running", PlatformJob.lease_expires_at > func.clock_timestamp(),
    ).with_for_update())
    if job_revision is None:
        return None
    capacity = await _lock_container_capacity(
        db, installation_id, release, canary=True, qualification=refresh_primary is None,
    )
    if not isinstance(capacity, _ContainerCapacity):
        return capacity
    if (
        job_revision != capacity.scope.deployment_revision
        or QUALIFICATION_CANARY_TENANT in capacity.container_tenants
    ):
        return None
    attempts = await db.scalar(select(func.count()).select_from(CloudflareWorkerReservation).where(
        CloudflareWorkerReservation.canary_job_id == job_id,
        CloudflareWorkerReservation.scope == CONTAINERS_SCOPE,
    ))
    if (attempts or 0) >= 2:
        return None
    retry_reason = None
    if replacement_for is not None or (attempts and refresh_primary is None):
        job = await db.get(PlatformJob, job_id)
        assert job is not None
        if replacement_for is not None:
            if (
                attempts != 1 or refresh_primary is not None or job.job_type != "capacity.cloudflare_enable"
                or job.started_at is None
            ):
                return None
            first = (await db.execute(select(CloudflareWorkerReservation, ExecutionWorker, container_deadline_sql()).join(
                ExecutionWorker, ExecutionWorker.id == CloudflareWorkerReservation.worker_id,
            ).where(
                CloudflareWorkerReservation.worker_id == replacement_for,
                CloudflareWorkerReservation.installation_id == installation_id,
                CloudflareWorkerReservation.scope == CONTAINERS_SCOPE,
                CloudflareWorkerReservation.deployment_revision == job_revision,
                CloudflareWorkerReservation.container_release == release.digest,
                CloudflareWorkerReservation.canary_job_id == job_id,
                CloudflareWorkerReservation.canary_lease_token == lease_token,
            ))).one_or_none()
            if first is None or first[2] is None:
                return None
            first_pin, first_worker, hard_deadline = first
            if (retry_reason := container_canary_replacement_reason(first_pin, first_worker)) is None:
                return None
            # A retired absent fence still cannot prevent a late provider
            # boot. Keep the replacement outside the first guest's lifetime.
            not_before = hard_deadline + CONTAINER_CLOCK_SKEW
            required = timedelta(seconds=2 * CANARY_DEADLINE_SECONDS + CONTAINER_CANARY_RETIRE_SECONDS)
            if max(capacity.now, not_before) + required >= job.started_at + timedelta(seconds=job.timeout_seconds):
                return None
            if capacity.now < not_before:
                return not_before - capacity.now
        elif job.job_type == "capacity.cloudflare_enable":
            # A successful pending proof can become stale or bind a different
            # release before a retry completes retirement. Preserve that
            # requalification path while requiring explicit replacement
            # evidence for any prior canary that failed to qualify.
            pin = CloudflareWorkerReservation
            if not (capacity.installation.deployment_evidence or {}).get(PENDING_QUALIFICATION_KEY) or not await db.scalar(
                select(exists().where(
                    pin.installation_id == installation_id, pin.scope == CONTAINERS_SCOPE,
                    pin.canary_job_id == job_id, pin.deployment_revision == job_revision,
                    pin.canary_ack_at.is_not(None), pin.canary_sdk_generation.is_not(None),
                    pin.container_stopped_at.is_not(None), ExecutionWorker.id == pin.worker_id,
                    ExecutionWorker.state == "retired", ExecutionWorker.capacity_resource_deleted_at.is_not(None),
                )),
            ):
                return None
    if refresh_primary is not None:
        if (
            capacity.live_containers + 1 >= capacity.limits.installation_instances
            or capacity.seats.occupied.total() + 1 >= capacity.seats.policy.installation_slots
            or capacity.shared_seats_remaining == 1
        ):
            return None
        linux = [worker for worker in capacity.workers if worker.runtime_profile == LINUX_RUNTIME_PROFILE]
        fitting_overflow = 0
        for dispatch, execution, workflow, approval in (await db.execute(_container_queue(capacity, release))).tuples():
            if primary_has_no_fit(refresh_primary, linux, capacity.now, dispatch.memory_request_bytes) and eligible_linux_review(
                dispatch=dispatch, execution=execution, workflow=workflow, approval=approval,
                installation=capacity.installation, policy=capacity.limits, release=release,
            ) is not None:
                fitting_overflow += 1
                if fitting_overflow == capacity.limits.queue_depth:
                    break
        if fitting_overflow < capacity.limits.queue_depth:
            return None
    if (await db.execute(current_container_application(
        capacity.installation, capacity.scope.deployment_revision, release.digest,
    ))).one_or_none() is None:
        return None
    reserved = await _create_container_reservation(
        db, capacity, release, controller_id=controller_id, tenant=QUALIFICATION_CANARY_TENANT,
        canary=(job_id, lease_token), qualification=refresh_primary is None,
    )
    if isinstance(reserved, CloudflareWorkerReservation) and refresh_primary is None:
        if retry_reason is not None:
            reserved.container_envelope = {**(reserved.container_envelope or {}), "canary_retry_reason": retry_reason}
        # Persist the next paid-start boundary before the canary can run,
        # even if this attempt loses its lease or cleanup never settles.
        record_egress_refresh_failure(capacity.installation, capacity.now, qualification=True)
    return reserved


async def _create_container_reservation(
    db: AsyncSession, capacity: _ContainerCapacity, release: VerifiedContainerRelease, *,
    controller_id: UUID, tenant: str, dispatch_id: UUID | None = None, execution_id: UUID | None = None,
    approval: str | None = None, canary: tuple[UUID, UUID] | None = None, qualification: bool = False,
) -> CloudflareWorkerReservation | ContainerAdmissionRefused | None:
    now, installation, scope = capacity.now, capacity.installation, capacity.scope
    limits = capacity.limits
    if canary is not None:
        # Keep the probe within a short start window and the minimum permitted runtime envelope.
        limits = limits.model_copy(update={"start_timeout_seconds": min(limits.start_timeout_seconds, 15),
                                          "lifetime_seconds": 121})
    envelope = container_envelope(limits, release.manifest.rates)
    period = usage_period(now)
    for start, end in (period, usage_period(period[1])):
        reservation_seconds = container_reserve_seconds(envelope, now, start, end)
        if not reservation_seconds:
            continue
        # Qualification is required to admit the joint revision. Its pin is
        # still metered against the hours budget, like refresh and workflows.
        if not qualification:
            usage = await db.scalar(select(container_account_usage(max(now, start), instance_seconds=True)).where(
                CloudflareInstallation.id == installation.id,
            ))
            if usage is None:
                return None
            if Decimal(usage) + reservation_seconds > limits.monthly_instance_hours * 3600:
                return ContainerAdmissionRefused("CF_CONTAINERS_INSTANCE_BUDGET_EXHAUSTED", end)
        cost = container_reserve_cost(envelope, now, start, end)
        estimate = await db.scalar(select(cloudflare_estimated_usage(max(now, start))).where(
            CloudflareInstallation.id == installation.id,
        ))
        if estimate is None or estimate + cost >= capacity.monthly_limit:
            return None
    worker_id, uid = uuid4(), uuid4()
    db.add(ExecutionWorker(
        id=worker_id, form="external", state="starting" if canary is not None else "reserved",
        runtime_profile=LINUX_RUNTIME_PROFILE,
        execution_lane="normal", capacity_scope=CONTAINERS_SCOPE, capacity_resource_uid=uid.hex,
        supported_handlers=[] if canary is not None else [CLOUDFLARE_WORKFLOW_HANDLER[0]],
        reserved_for_dispatch_id=dispatch_id,
        version=get_version(),
        memory_limit_bytes=4 * 1024**3, launched_by=controller_id,
    ))
    await db.flush()
    reservation = CloudflareWorkerReservation(
        worker_id=worker_id, installation_id=installation.id, scope=CONTAINERS_SCOPE,
        deployment_revision=scope.deployment_revision, control_root_version=installation.control_root_version,
        canary_job_id=canary[0] if canary else None, canary_lease_token=canary[1] if canary else None,
        container_tenant=tenant, container_release=release.digest,
        container_reserved_at=now, container_envelope={
            **envelope, "approval": approval, "instance_type": limits.instance_type,
            "execution_id": str(execution_id) if execution_id is not None else None,
            "credential_version": scope.bearer_version,
            "ingress_bytes": limits.ingress_bytes,
            "image_digest": release.manifest.image_digest,
            "start_deadline": (now + timedelta(seconds=limits.start_timeout_seconds)).isoformat(),
            **({"probe_nonce": new_nonce()} if canary else {}),
        },
    )
    db.add(reservation)
    await db.flush()
    return reservation
