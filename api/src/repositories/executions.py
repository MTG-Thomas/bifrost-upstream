"""
Execution Repository

Database operations for workflow executions.
Creates and updates Execution rows and stores their ExecutionLog entries.
"""

import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import ColumnElement, select, update

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

from shared.run_lineage import lineage_columns
from src.core.log_safety import log_safe
from src.core.workflow_result import EncodedWorkflowResult, encode_workflow_result
from src.models import Execution, ExecutionLog
from src.models.enums import ExecutionStatus
from src.models.orm.execution_workers import ExecutionWorker, ExecutionWorkerClaim
from src.repositories.base import BaseRepository
from src.services.durable_impersonation import pending_durable_impersonation

logger = logging.getLogger(__name__)


def owned_workflow_run_predicates(worker_id: UUID) -> tuple[ColumnElement[bool], ...]:
    """Match only live runs still claimed by the writing executor."""
    return (
        Execution.status.in_((ExecutionStatus.RUNNING, ExecutionStatus.CANCELLING)),
        select(ExecutionWorkerClaim.worker_id)
        .join(ExecutionWorker, ExecutionWorker.id == ExecutionWorkerClaim.worker_id)
        .where(
            ExecutionWorkerClaim.worker_id == worker_id,
            ExecutionWorkerClaim.family == "workflow_execution",
            ExecutionWorkerClaim.subject_id == Execution.id,
            ExecutionWorker.state.in_(("ready", "draining")),
        )
        .exists(),
    )


def _make_json_safe(value: Any) -> Any:
    """Return a workflow result normalized for PostgreSQL JSONB."""
    if isinstance(value, EncodedWorkflowResult):
        return value.value
    return encode_workflow_result(value).value


class ExecutionRepository(BaseRepository[Execution]):
    """Repository for execution operations."""

    model = Execution

    async def create_execution(
        self,
        execution_id: str,
        workflow_name: str,
        parameters: dict[str, Any],
        org_id: str | None,
        user_id: str,
        user_name: str,
        form_id: str | None = None,
        api_key_id: str | None = None,
        status: ExecutionStatus = ExecutionStatus.RUNNING,
        execution_model: str | None = None,
        workflow_id: str | None = None,
        check_existing: bool = True,
        *,
        lineage: dict[str, str] | None,
        impersonation_provenance: dict[str, str] | None = None,
        execution_origin: str | None = None,
        agent_id: str | None = None,
        credential_version: int | None = None,
        owner_worker_id: UUID | None = None,
    ) -> Execution | None:
        """
        Create a new execution record.

        Called by worker when it picks up a job from the queue,
        or by sync execution path.

        Args:
            execution_id: Execution ID (from Redis pending record)
            workflow_name: Name of workflow to execute
            parameters: Workflow input parameters
            org_id: Organization ID (None for GLOBAL scope)
            user_id: User ID who initiated execution (system user for API key executions)
            user_name: Display name of user
            form_id: Optional form ID if triggered by form
            api_key_id: Optional workflow ID whose API key triggered this execution
            status: Initial status (default RUNNING)
            execution_model: Which system ran the execution ('process' or 'thread')
            lineage: Run lineage from the pending record (RunLineage.bound).
                None leaves a pre-existing row's lineage as it is.
            credential_version: The format of the credentials this run will
                receive (``tokens.credential_version_for``); None is legacy.
            owner_worker_id: When set, update metadata only on a live row
                already claimed by this worker, preserving its status.

        Returns:
            Created or updated Execution, or None if ownership was lost.
        """
        from shared.execution_provenance import execution_provenance

        provenance = execution_provenance(execution_origin, agent_id)

        # Parse org_id - strip "ORG:" prefix if present
        parsed_org_id = None
        if org_id and org_id != "GLOBAL":
            if org_id.startswith("ORG:"):
                parsed_org_id = UUID(org_id[4:])
            else:
                parsed_org_id = UUID(org_id)

        # Parse user_id
        parsed_user_id = UUID(user_id)

        # Parse form_id if present
        parsed_form_id = UUID(form_id) if form_id else None

        # Parse api_key_id if present
        parsed_api_key_id = UUID(api_key_id) if api_key_id else None

        # Parse workflow_id if present
        parsed_workflow_id = UUID(workflow_id) if workflow_id else None

        from src.worker.remote.fencing import fence_remote_owner

        if not await fence_remote_owner(self.session):
            return None
        if owner_worker_id is not None:
            # A claimed dispatch already has a row. Lock the matching row
            # through the metadata write so recovery cannot end it in between.
            existing = await self.session.scalar(
                select(Execution)
                .where(Execution.id == UUID(execution_id), *owned_workflow_run_predicates(owner_worker_id))
                .with_for_update()
            )
            if existing is None:
                return None
        else:
            existing = (
                await self.session.get(Execution, UUID(execution_id))
                if check_existing
                else None
            )
        if existing is not None:
            existing.workflow_name = workflow_name
            existing.workflow_id = parsed_workflow_id
            if owner_worker_id is None:
                existing.status = status
            existing.parameters = parameters
            existing.executed_by = parsed_user_id
            existing.executed_by_name = user_name
            existing.organization_id = parsed_org_id
            existing.form_id = parsed_form_id
            existing.api_key_id = parsed_api_key_id
            existing.execution_model = execution_model
            existing.started_at = datetime.now(timezone.utc)
            existing.execution_origin = provenance.origin
            existing.agent_id = provenance.agent_id
            existing.credential_version = credential_version
            if lineage is not None:
                for column, value in lineage_columns(lineage).items():
                    setattr(existing, column, value)
            if impersonation_provenance is not None:
                for column, value in pending_durable_impersonation(impersonation_provenance).columns().items():
                    setattr(existing, column, value)
            await self.session.flush()
            await self.session.refresh(existing)
            logger.info(
                f"Updated pre-existing execution record: {execution_id} "
                f"(status={status.value})"
            )
            return existing

        execution = Execution(
            id=UUID(execution_id),
            workflow_name=workflow_name,
            workflow_id=parsed_workflow_id,
            status=status,
            parameters=parameters,
            executed_by=parsed_user_id,
            executed_by_name=user_name,
            organization_id=parsed_org_id,
            form_id=parsed_form_id,
            api_key_id=parsed_api_key_id,
            execution_model=execution_model,
            started_at=datetime.now(timezone.utc),
            execution_origin=provenance.origin,
            agent_id=provenance.agent_id,
            credential_version=credential_version,
            **lineage_columns(lineage),
            **pending_durable_impersonation(impersonation_provenance).columns(),
        )

        self.session.add(execution)
        await self.session.flush()
        if check_existing:
            # Preserve the historical repository contract for callers that do
            # not know whether the row already exists. Immediate workflow
            # dispatches pass check_existing=False and do not need DB-generated
            # values before committing the known-new row.
            await self.session.refresh(execution)

        logger.info(f"Created execution record: {execution_id} (status={status.value})")
        return execution

    async def update_execution(
        self,
        execution_id: str,
        status: ExecutionStatus,
        result: Any = None,
        error_message: str | None = None,
        error_type: str | None = None,
        duration_ms: int | None = None,
        logs: list[dict] | None = None,
        variables: dict | None = None,
        execution_context: dict | None = None,
        metrics: dict | None = None,
        time_saved: int | None = None,
        value: float | None = None,
        owner_worker_id: UUID | None = None,
        *,
        error_details: dict[str, Any] | None = None,
    ) -> bool:
        """
        Update an execution record with results.

        An executor passes its incarnation as ``owner_worker_id``: its result
        is written only while the run is still running and that executor
        still holds its claim, so the late result of an executor declared
        lost never overwrites how the run ended. Returns whether the row
        was written.

        Args:
            execution_id: Execution ID
            status: New status
            result: Execution result
            error_message: Error message if failed
            error_type: Error type if failed.
            error_details: Structured recovery details for a failed execution.
            duration_ms: Execution duration in milliseconds
            logs: Execution logs to persist
            variables: Runtime variables normalized for JSONB
            execution_context: Execution context normalized for JSONB
            metrics: Resource metrics (peak_memory_bytes, cpu_*_seconds)
            time_saved: Final time saved in minutes
            value: Final value generated
        """
        # Get status value if it's an enum
        status_value = status.value if hasattr(status, "value") else status

        # A remote launcher's API control owner may have been replaced while
        # its child was finishing. The fence holds the worker row's shared
        # lock through this session's transaction, so the replacement either
        # happens before this check (and refuses the result) or after this
        # write commits.
        from src.worker.remote.fencing import fence_remote_owner

        if not await fence_remote_owner(self.session):
            return False

        # Build update values
        update_values: dict[str, Any] = {
            "status": status_value,
        }

        if result is not None:
            normalized = _make_json_safe(result)
            update_values["result"] = normalized
            # Normalize result_type to frontend-friendly values
            python_type = result.python_type if isinstance(result, EncodedWorkflowResult) else type(result).__name__
            if python_type == "str":
                update_values["result_type"] = "html" if isinstance(normalized, str) and normalized.strip().startswith("<") else "text"
            else:
                update_values["result_type"] = "json"

        if error_message is not None:
            update_values["error_message"] = error_message
        if error_type is not None:
            update_values["error_type"] = error_type
        if error_details is not None:
            update_values["error_details"] = _make_json_safe(error_details)

        if duration_ms is not None:
            update_values["duration_ms"] = duration_ms
            update_values["completed_at"] = datetime.now(timezone.utc)

        if variables is not None:
            update_values["variables"] = variables

        if execution_context is not None:
            update_values["execution_context"] = execution_context

        # Resource metrics
        if metrics is not None:
            if "peak_memory_bytes" in metrics:
                update_values["peak_memory_bytes"] = metrics["peak_memory_bytes"]
            if "process_rss_bytes" in metrics:
                update_values["process_rss_bytes"] = metrics["process_rss_bytes"]
            if "cpu_user_seconds" in metrics:
                update_values["cpu_user_seconds"] = metrics["cpu_user_seconds"]
            if "cpu_system_seconds" in metrics:
                update_values["cpu_system_seconds"] = metrics["cpu_system_seconds"]
            if "cpu_total_seconds" in metrics:
                update_values["cpu_total_seconds"] = metrics["cpu_total_seconds"]
            if "peak_cpu_cores" in metrics:
                update_values["peak_cpu_cores"] = metrics["peak_cpu_cores"]
            if "peak_process_rss_bytes" in metrics:
                update_values["peak_process_rss_bytes"] = metrics["peak_process_rss_bytes"]
            if "peak_memory_growth_bytes" in metrics:
                update_values["peak_memory_growth_bytes"] = metrics["peak_memory_growth_bytes"]

        # Economics
        if time_saved is not None:
            update_values["time_saved"] = time_saved
        if value is not None:
            update_values["value"] = value

        # Execute update
        statement = update(Execution).where(Execution.id == UUID(execution_id))
        if owner_worker_id is not None:
            statement = statement.where(*owned_workflow_run_predicates(owner_worker_id))
        written = (
            await self.session.execute(
                statement.values(**update_values).returning(Execution.workflow_id)
            )
        ).one_or_none()
        if written is None:
            return False
        workflow_id = written.workflow_id
        growth = (metrics or {}).get("peak_memory_growth_bytes")
        if workflow_id is not None and growth is not None:
            from src.services.memory_requests import record_peak_growth

            await record_peak_growth(
                self.session, workflow_id, growth, (metrics or {}).get("code_hash")
            )

        # Store logs in ExecutionLog table
        if logs:
            for idx, log_entry in enumerate(logs):
                log_record = ExecutionLog(
                    execution_id=UUID(execution_id),
                    sequence=idx,
                    timestamp=datetime.fromisoformat(log_entry["timestamp"]) if isinstance(log_entry.get("timestamp"), str) else datetime.now(timezone.utc),
                    level=log_entry.get("level", "info").upper(),
                    message=log_entry.get("message", ""),
                    log_metadata=log_entry.get("data"),
                )
                self.session.add(log_record)

        await self.session.flush()
        logger.debug(f"Updated execution {log_safe(execution_id)} to status {log_safe(status_value)}")
        return True


# =============================================================================
# Standalone Functions (for use by workers/consumers that manage their own sessions)
# =============================================================================


async def create_execution(
    execution_id: str,
    workflow_name: str,
    parameters: dict[str, Any],
    org_id: str | None,
    user_id: str,
    user_name: str,
    form_id: str | None = None,
    api_key_id: str | None = None,
    status: ExecutionStatus = ExecutionStatus.RUNNING,
    execution_model: str | None = None,
    workflow_id: str | None = None,
    session: "AsyncSession | None" = None,
    check_existing: bool = True,
    *,
    lineage: dict[str, str] | None,
    impersonation_provenance: dict[str, str] | None = None,
    execution_origin: str | None = None,
    agent_id: str | None = None,
    credential_version: int | None = None,
    owner_worker_id: UUID | None = None,
) -> bool:
    """
    Create a new execution record in PostgreSQL.

    Standalone function for workers/consumers that manage their own DB sessions.

    Args:
        execution_model: Which system ran the execution ('process' or 'thread')
        session: Optional database session. If provided, uses it and
                 caller is responsible for commit. If None, creates own session.
    """
    from sqlalchemy.ext.asyncio import AsyncSession as AsyncSessionType

    from src.core.database import get_session_factory

    async def _do_create(db: AsyncSessionType) -> bool:
        repo = ExecutionRepository(db)
        execution = await repo.create_execution(
            execution_id=execution_id,
            workflow_name=workflow_name,
            parameters=parameters,
            org_id=org_id,
            user_id=user_id,
            user_name=user_name,
            form_id=form_id,
            api_key_id=api_key_id,
            status=status,
            execution_model=execution_model,
            workflow_id=workflow_id,
            check_existing=check_existing,
            lineage=lineage,
            impersonation_provenance=impersonation_provenance,
            execution_origin=execution_origin,
            agent_id=agent_id,
            credential_version=credential_version,
            owner_worker_id=owner_worker_id,
        )
        return execution is not None

    if session is not None:
        # Use provided session (caller manages commit)
        return await _do_create(session)
    else:
        # Backward compatible: create own session
        session_factory = get_session_factory()
        async with session_factory() as db:
            written = await _do_create(db)
            await db.commit()
            return written


async def update_execution(
    execution_id: str,
    status: ExecutionStatus,
    result: Any = None,
    error_message: str | None = None,
    error_type: str | None = None,
    duration_ms: int | None = None,
    logs: list[dict] | None = None,
    variables: dict | None = None,
    execution_context: dict | None = None,
    metrics: dict | None = None,
    time_saved: int | None = None,
    value: float | None = None,
    session: "AsyncSession | None" = None,
    owner_worker_id: UUID | None = None,
    *,
    error_details: dict[str, Any] | None = None,
) -> bool:
    """
    Update an execution record with results; whether it was written.

    Standalone function for workers/consumers that manage their own DB sessions.

    Args:
        session: Optional database session. If provided, uses it and
                 caller is responsible for commit. If None, creates own session.
        owner_worker_id: The writing executor (see
                 ``ExecutionRepository.update_execution``).
    """
    from sqlalchemy.ext.asyncio import AsyncSession as AsyncSessionType

    from src.core.database import get_session_factory

    async def _do_update(db: AsyncSessionType) -> bool:
        repo = ExecutionRepository(db)
        return await repo.update_execution(
            execution_id=execution_id,
            status=status,
            result=result,
            error_message=error_message,
            error_type=error_type,
            error_details=error_details,
            duration_ms=duration_ms,
            logs=logs,
            variables=variables,
            execution_context=execution_context,
            metrics=metrics,
            time_saved=time_saved,
            value=value,
            owner_worker_id=owner_worker_id,
        )

    if session is not None:
        # Use provided session (caller manages commit)
        return await _do_update(session)
    # Backward compatible: create own session
    session_factory = get_session_factory()
    async with session_factory() as db:
        written = await _do_update(db)
        await db.commit()
    return written
