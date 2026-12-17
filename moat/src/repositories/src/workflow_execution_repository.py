import contextlib
import hashlib
import zlib
from datetime import datetime, timezone
from typing import Iterator

from app_logger import Logger, get_logger
from database import Database
from models import WorkflowExecutionDbo, WorkflowStepExecutionDbo
from sqlalchemy import delete, desc, func, or_, select, text, update

from .repository_base import RepositoryBase

logger: Logger = get_logger("repositories.workflow_execution")

PG_ADVISORY_LOCK_NAMESPACE: int = 0x4D4F4154  # "MOAT"


def _signed_int32(unsigned: int) -> int:
    return unsigned - (1 << 32) if unsigned >= (1 << 31) else unsigned


def _mysql_lock_key(workflow_name: str) -> str:
    raw: str = f"moat_workflow:{workflow_name}"
    if len(raw) <= 64:
        return raw
    digest: str = hashlib.sha256(workflow_name.encode()).hexdigest()[:48]
    return f"moat_workflow:{digest}"


class WorkflowExecutionRepository(RepositoryBase):

    @staticmethod
    def create_execution(
        session,
        workflow_name: str,
        trigger_type: str,
        status: str = "queued",
        triggered_by_execution_id: int | None = None,
        created_at: datetime | None = None,
    ) -> WorkflowExecutionDbo:
        execution = WorkflowExecutionDbo(
            workflow_name=workflow_name,
            trigger_type=trigger_type,
            triggered_by_execution_id=triggered_by_execution_id,
            status=status,
            created_at=created_at or datetime.now(timezone.utc),
        )
        session.add(execution)
        session.flush()
        return execution

    @staticmethod
    def get_execution_by_id(session, execution_id: int) -> WorkflowExecutionDbo | None:
        return session.get(WorkflowExecutionDbo, execution_id)

    @staticmethod
    def update_execution(session, execution_id: int, **values) -> None:
        session.execute(
            update(WorkflowExecutionDbo)
            .where(WorkflowExecutionDbo.id == execution_id)
            .values(**values)
        )

    @staticmethod
    def fail_running_executions(
        session, workflow_name: str, exclude_id: int, error: str
    ) -> list[int]:
        """Mark other running executions of workflow_name, and their running steps, as failed; returns their ids."""
        ids: list[int] = list(
            session.scalars(
                select(WorkflowExecutionDbo.id).where(
                    WorkflowExecutionDbo.workflow_name == workflow_name,
                    WorkflowExecutionDbo.status == "running",
                    WorkflowExecutionDbo.id != exclude_id,
                )
            ).all()
        )
        if not ids:
            return ids
        now: datetime = datetime.now(timezone.utc)
        session.execute(
            update(WorkflowStepExecutionDbo)
            .where(
                WorkflowStepExecutionDbo.workflow_execution_id.in_(ids),
                WorkflowStepExecutionDbo.status == "running",
            )
            .values(status="failure", error=error, completed_at=now)
        )
        session.execute(
            update(WorkflowExecutionDbo)
            .where(WorkflowExecutionDbo.id.in_(ids))
            .values(status="failure", error=error, completed_at=now)
        )
        return ids

    @staticmethod
    def get_active_queued_execution_id(
        session, workflow_name: str, created_after: datetime
    ) -> int | None:
        return session.scalar(
            select(WorkflowExecutionDbo.id)
            .where(
                WorkflowExecutionDbo.workflow_name == workflow_name,
                WorkflowExecutionDbo.status == "queued",
                WorkflowExecutionDbo.created_at > created_after,
            )
            .order_by(desc(WorkflowExecutionDbo.id))
            .limit(1)
        )

    @staticmethod
    def create_step_execution(
        session,
        workflow_execution_id: int,
        step_index: int,
        action: str,
        status: str = "running",
        error: str | None = None,
        result: str | None = None,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
    ) -> WorkflowStepExecutionDbo:
        step = WorkflowStepExecutionDbo(
            workflow_execution_id=workflow_execution_id,
            step_index=step_index,
            action=action,
            status=status,
            error=error,
            result=result,
            started_at=started_at or datetime.now(timezone.utc),
            completed_at=completed_at,
        )
        session.add(step)
        session.flush()
        return step

    @staticmethod
    def update_step_execution(session, step_id: int, **values) -> None:
        session.execute(
            update(WorkflowStepExecutionDbo)
            .where(WorkflowStepExecutionDbo.id == step_id)
            .values(**values)
        )

    @staticmethod
    def delete_steps_for_execution(session, execution_id: int) -> int:
        return session.execute(
            delete(WorkflowStepExecutionDbo).where(
                WorkflowStepExecutionDbo.workflow_execution_id == execution_id
            )
        ).rowcount

    @staticmethod
    def get_latest_by_workflow_names(
        session, workflow_names: list[str]
    ) -> dict[str, WorkflowExecutionDbo]:
        if not workflow_names:
            return {}
        latest_ids = (
            select(func.max(WorkflowExecutionDbo.id))
            .where(WorkflowExecutionDbo.workflow_name.in_(workflow_names))
            .group_by(WorkflowExecutionDbo.workflow_name)
        )
        return {
            execution.workflow_name: execution
            for execution in session.scalars(
                select(WorkflowExecutionDbo).where(
                    WorkflowExecutionDbo.id.in_(latest_ids)
                )
            )
        }

    @staticmethod
    def get_executions_paginated(
        session,
        page_number: int,
        page_size: int,
        search_term: str = "",
        statuses: list[str] | None = None,
    ) -> tuple[int, list[WorkflowExecutionDbo]]:
        query = select(WorkflowExecutionDbo)
        if statuses:
            query = query.where(WorkflowExecutionDbo.status.in_(statuses))
        for term in search_term.split():
            # "#123" (or "123") also finds run 123, which is how runs link to the run that queued them
            run_id: str = term.removeprefix("#")
            wildcard: str = f"%{term}%"
            query = query.where(
                or_(
                    WorkflowExecutionDbo.workflow_name.ilike(wildcard),
                    WorkflowExecutionDbo.status.ilike(wildcard),
                    WorkflowExecutionDbo.trigger_type.ilike(wildcard),
                    *([WorkflowExecutionDbo.id == int(run_id)] if run_id.isdigit() else []),
                )
            )
        total_count: int = (
            session.scalar(select(func.count()).select_from(query.subquery())) or 0
        )
        executions: list[WorkflowExecutionDbo] = list(
            session.scalars(
                query.order_by(desc(WorkflowExecutionDbo.id))
                .offset(page_number * page_size)
                .limit(page_size)
            ).all()
        )
        return total_count, executions

    @staticmethod
    def get_steps_for_execution(
        session, execution_id: int
    ) -> list[WorkflowStepExecutionDbo]:
        return list(
            session.scalars(
                select(WorkflowStepExecutionDbo)
                .where(WorkflowStepExecutionDbo.workflow_execution_id == execution_id)
                .order_by(WorkflowStepExecutionDbo.step_index, WorkflowStepExecutionDbo.id)
            ).all()
        )

    @staticmethod
    def delete_finished_before(
        session, cutoff: datetime, batch_size: int = 1000
    ) -> int:
        """Delete finished executions and their steps older than cutoff; returns deleted execution count."""
        executions = WorkflowExecutionDbo
        # Query IDs first because MySQL cannot modify a table in a statement that also selects from it.
        ids: list[int] = list(
            session.scalars(
                select(executions.id).where(
                    executions.status.not_in(("queued", "running")),
                    func.coalesce(executions.completed_at, executions.created_at)
                    < cutoff,
                )
            ).all()
        )
        for start in range(0, len(ids), batch_size):
            batch: list[int] = ids[start : start + batch_size]
            # Newer runs keep their row, clearing only their FK link to the pruned trigger run.
            session.execute(
                update(executions)
                .where(executions.triggered_by_execution_id.in_(batch))
                .values(triggered_by_execution_id=None)
            )
            session.execute(
                delete(WorkflowStepExecutionDbo).where(
                    WorkflowStepExecutionDbo.workflow_execution_id.in_(batch)
                )
            )
            session.execute(delete(executions).where(executions.id.in_(batch)))
        return len(ids)

    @staticmethod
    @contextlib.contextmanager
    def workflow_lock(database: Database, workflow_name: str) -> Iterator[None]:
        """
        Acquire a session-scoped database lock for workflow_name so at most one run executes at a time
        and crashed workers release the lock automatically with their database connection.
        """
        with database.engine.connect() as connection:
            if connection.dialect.name == "postgresql":
                crc: int = zlib.crc32(f"workflow:{workflow_name}".encode())
                params: dict = {
                    "ns": PG_ADVISORY_LOCK_NAMESPACE,
                    "key": _signed_int32(crc),
                }
                connection.execute(
                    text(
                        "SELECT pg_advisory_lock(CAST(:ns AS integer), CAST(:key AS integer))"
                    ),
                    params,
                )
                unlock = text(
                    "SELECT pg_advisory_unlock(CAST(:ns AS integer), CAST(:key AS integer))"
                )
            else:
                params = {"key": _mysql_lock_key(workflow_name)}
                acquired = connection.execute(
                    text("SELECT GET_LOCK(:key, -1)"), params
                ).scalar()
                if acquired != 1:
                    raise RuntimeError(
                        f"Failed to acquire database workflow lock for {workflow_name!r} (result={acquired})"
                    )
                unlock = text("SELECT RELEASE_LOCK(:key)")
            # End the transaction so the lock connection does not sit idle-in-transaction during long runs.
            connection.commit()
            logger.debug(f"Acquired workflow lock for {workflow_name!r}")
            try:
                yield
            finally:
                try:
                    connection.execute(unlock, params)
                    connection.commit()
                    logger.debug(f"Released workflow lock for {workflow_name!r}")
                except Exception as e:
                    logger.warning(
                        f"Could not explicitly release workflow lock for {workflow_name!r} "
                        f"(connection may have closed): {e}"
                    )
