import contextlib
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterator

from app_logger import Logger, get_logger
from database import Database
from events import EventLogger
from ingestor import IngestionController
from models import ObjectTypeEnum, OpaBundleDbo, WorkflowExecutionDbo, WorkflowStepExecutionDbo
from policy_evaluator import PolicyEvaluator
from services.bundle import BundleService
from sqlalchemy import delete, func, select, text, update
from .celery_app import RUN_TASK_NAME, celery_app, to_crontab
from .workflow_config import WorkflowConfig

logger: Logger = get_logger("workflow")

TRIGGER_TYPES: tuple[str, ...] = ("cron", "interval", "bundle_change", "manual", "workflow_success")
# shortcut: a queued row whose celery message was lost (e.g. redis restarted) blocks new runs of
# its workflow until it is this old; add a reaper if that happens in practice
QUEUED_EXPIRY: timedelta = timedelta(hours=6)
# the events each action can fire, which a later step can name in its `when`
ACTION_EVENTS: dict[str, str] = {"refresh_bundle": "bundle_change"}


@dataclass
class StepResult:
    """What an action returns: a line for the run history, and optionally an event that queues workflows."""

    result: str = ""
    event: str | None = None


class SkipWorkflow(Exception):
    """Raised by an action when there is nothing to do: the run ends as skipped and starts no downstream workflows."""


class WorkflowRunner:
    """
    Runs config-defined workflows. A workflow's trigger starts it, then its steps run
    in order; the first failing or skipping step stops the run. A step with `when: <event>`
    runs only if an earlier step of the run fired that event (refresh_bundle fires
    bundle_change for a new bundle); otherwise it is skipped and so is the run. Each
    execution and step is recorded in workflow_executions / workflow_step_executions.

    Only one run of a workflow happens at a time, and at most one more waits queued:
    triggers that arrive meanwhile are folded into the queued run, as every run reads
    the latest state anyway.
    """

    def __init__(self, database: Database, event_logger: EventLogger):
        self.database: Database = database
        self.event_logger: EventLogger = event_logger
        self.actions: dict[str, Callable[..., StepResult | None]] = {
            "ingest": lambda object_type, **kwargs: IngestionController().ingest(
                object_type=ObjectTypeEnum(object_type), **kwargs
            ),
            "refresh_bundle": self._refresh_bundle,
            "clean_up_bundles": self._clean_up_bundles,
            "clean_up_workflow_history": self._clean_up_workflow_history,
            "evaluate_policy": lambda: StepResult(result=PolicyEvaluator().evaluate()),
        }
        self.config: WorkflowConfig = WorkflowConfig().load()
        self.workflows: dict = self.config.workflows or {}
        self.validate()

    def validate(self) -> None:
        # fail at startup rather than mid-run on a typo in config
        if self.config.scheduler not in ("native", "kubernetes"):
            raise ValueError("workflow.scheduler must be 'native' or 'kubernetes'")

        for name, workflow in self.workflows.items():
            trigger: dict = workflow.get("trigger") or {}
            if trigger.get("type") not in TRIGGER_TYPES:
                raise ValueError(
                    f"Workflow {name!r}: trigger type must be one of {TRIGGER_TYPES}"
                )
            if trigger["type"] == "cron":
                try:
                    to_crontab(trigger.get("cron", ""))
                except ValueError as e:
                    raise ValueError(
                        f"Workflow {name!r}: invalid cron {trigger.get('cron')!r}: {e}"
                    )
            if trigger["type"] == "interval":
                if self.config.scheduler == "kubernetes":
                    raise ValueError(
                        f"Workflow {name!r}: interval triggers need the native scheduler, use cron"
                    )
                if int(trigger.get("interval_s", 0)) <= 0:
                    raise ValueError(f"Workflow {name!r}: interval trigger needs interval_s > 0")
            if trigger["type"] == "workflow_success" and trigger.get("workflow") not in self.workflows:
                raise ValueError(
                    f"Workflow {name!r}: workflow_success trigger names unknown workflow {trigger.get('workflow')!r}"
                )
            if not workflow.get("steps"):
                raise ValueError(f"Workflow {name!r}: no steps defined")
            earlier_events: set[str] = set()
            for step in workflow["steps"]:
                if step.get("action") not in self.actions:
                    raise ValueError(
                        f"Workflow {name!r}: unknown action {step.get('action')!r}, expected one of {list(self.actions)}"
                    )
                if step.get("when") and step["when"] not in earlier_events:
                    raise ValueError(
                        f"Workflow {name!r}: step {step['action']!r} waits for {step['when']!r}, "
                        f"which no earlier step fires (events: {ACTION_EVENTS})"
                    )
                if step["action"] in ACTION_EVENTS:
                    earlier_events.add(ACTION_EVENTS[step["action"]])

        # each workflow has one trigger, so following upstream links from every workflow finds any cycle
        upstream: dict[str, str] = {
            name: workflow["trigger"]["workflow"]
            for name, workflow in self.workflows.items()
            if workflow["trigger"]["type"] == "workflow_success"
        }
        for name in upstream:
            seen: set[str] = set()
            current: str = name
            while current in upstream:
                if current in seen:
                    raise ValueError(f"Workflow {name!r}: workflow_success triggers form a cycle")
                seen.add(current)
                current = upstream[current]

    def _check_name(self, name: str) -> None:
        if name not in self.workflows:
            raise ValueError(f"Unknown workflow {name!r}, expected one of {list(self.workflows)}")

    def _add(self, dbo) -> int:
        with self.database.Session.begin() as session:
            session.add(dbo)
            session.flush()
            return dbo.id

    def _update(self, dbo_class, dbo_id: int, **values) -> None:
        with self.database.Session.begin() as session:
            session.execute(update(dbo_class).where(dbo_class.id == dbo_id).values(**values))

    def _queued_execution_id(self, name: str) -> int | None:
        with self.database.Session() as session:
            return session.scalar(
                select(WorkflowExecutionDbo.id).where(
                    WorkflowExecutionDbo.workflow_name == name,
                    WorkflowExecutionDbo.status == "queued",
                    WorkflowExecutionDbo.created_at > datetime.now(timezone.utc) - QUEUED_EXPIRY,
                )
            )

    @contextlib.contextmanager
    def _lock(self, name: str) -> Iterator[None]:
        """
        Waits until no other run of the workflow holds the lock. The lock belongs to a
        database session, so a crashed celery worker or pod releases it with its connection.
        """
        with self.database.engine.connect() as connection:
            if connection.dialect.name == "postgresql":
                key: dict = {"key": zlib.crc32(f"workflow:{name}".encode())}
                connection.execute(text("SELECT pg_advisory_lock(:key)"), key)
                unlock = text("SELECT pg_advisory_unlock(:key)")
            else:
                key = {"key": f"moat_workflow:{name}"[:64]}
                connection.execute(text("SELECT GET_LOCK(:key, -1)"), key)
                unlock = text("SELECT RELEASE_LOCK(:key)")
            # end the transaction so the connection does not sit idle in one for the whole run
            connection.commit()
            try:
                yield
            finally:
                connection.execute(unlock, key)
                connection.commit()

    def enqueue(self, name: str, trigger_type: str, triggered_by: int | None = None) -> int:
        """Record a queued execution and hand it to a celery worker, unless one is already queued."""
        self._check_name(name)
        queued_id: int | None = self._queued_execution_id(name)
        if queued_id is not None:
            logger.info(f"Workflow {name} is already queued (execution {queued_id})")
            return queued_id
        execution_id: int = self._add(
            WorkflowExecutionDbo(
                workflow_name=name,
                trigger_type=trigger_type,
                triggered_by_execution_id=triggered_by,
                status="queued",
                created_at=datetime.now(timezone.utc),
            )
        )
        try:
            celery_app.send_task(RUN_TASK_NAME, args=(name, trigger_type, execution_id))
        except Exception as e:
            # otherwise the row would sit in "queued" forever
            self._update(WorkflowExecutionDbo, execution_id, status="failure", error=str(e)[:4096])
            raise
        logger.info(f"Queued workflow {name} (execution {execution_id})")
        return execution_id

    def enqueue_triggered(self, trigger_type: str, triggered_by: int | None = None) -> None:
        for name, workflow in self.workflows.items():
            if workflow["trigger"]["type"] == trigger_type:
                self.enqueue(name=name, trigger_type=trigger_type, triggered_by=triggered_by)

    def run(self, name: str, trigger_type: str = "manual", execution_id: int | None = None) -> bool:
        """Runs the workflow once the lock is free; False if a step failed."""
        self._check_name(name)
        if execution_id is None:
            # started directly (beat, CLI) rather than through enqueue()
            queued_id: int | None = self._queued_execution_id(name)
            if queued_id is not None:
                logger.info(f"Workflow {name} is already queued (execution {queued_id}), not starting another")
                return True
            execution_id = self._add(
                WorkflowExecutionDbo(
                    workflow_name=name,
                    trigger_type=trigger_type,
                    status="queued",
                    created_at=datetime.now(timezone.utc),
                )
            )
        with self._lock(name):
            status, events = self._run_steps(name, execution_id)

        # after the lock, so the next run can start while these are queued
        if status == "success":
            self._enqueue_downstream(name, execution_id)
        for event in events:
            self._fire(event, execution_id)
        return status != "failure"

    def _run_steps(self, name: str, execution_id: int) -> tuple[str, list[str]]:
        """The run's status and the events its steps fired."""
        self._update(WorkflowExecutionDbo, execution_id, status="running", started_at=datetime.now(timezone.utc))

        logger.info(f"Starting workflow {name} (execution {execution_id})")
        context: dict = {"workflow": name, "execution_id": execution_id}
        self.event_logger.log_event(asset="workflow", action="start", context=context)

        error: str | None = None
        skipped: str | None = None
        events: list[str] = []
        for index, step in enumerate(self.workflows[name]["steps"]):
            outcome = None
            condition: str | None = step.get("when")
            if condition and condition not in events:
                skipped = f"step {index} ({step['action']}): no {condition} in this run"
                logger.info(f"Workflow {name} skipped at {skipped}")
                self._add(
                    WorkflowStepExecutionDbo(
                        workflow_execution_id=execution_id,
                        step_index=index,
                        action=step["action"],
                        status="skipped",
                        error=skipped,
                        started_at=datetime.now(timezone.utc),
                        completed_at=datetime.now(timezone.utc),
                    )
                )
                break
            step_id: int = self._add(
                WorkflowStepExecutionDbo(
                    workflow_execution_id=execution_id,
                    step_index=index,
                    action=step["action"],
                    status="running",
                    started_at=datetime.now(timezone.utc),
                )
            )
            try:
                logger.info(f"Workflow {name}: running step {index} ({step['action']})")
                returned = self.actions[step["action"]](**(step.get("args") or {}))
                # anything other than a StepResult (e.g. an ingestion's return value) carries nothing to record
                outcome = returned if isinstance(returned, StepResult) else None
                if outcome and outcome.event:
                    events.append(outcome.event)
            except SkipWorkflow as e:
                skipped = f"step {index} ({step['action']}): {e}"[:4096]
                logger.info(f"Workflow {name} skipped at {skipped}")
            except Exception as e:
                error = f"step {index} ({step['action']}): {e}"[:4096]
                logger.error(f"Workflow {name} failed at {error}")

            self._update(
                WorkflowStepExecutionDbo,
                step_id,
                status="failure" if error else "skipped" if skipped else "success",
                error=error or skipped,
                result=outcome.result[:1024] if outcome and outcome.result else None,
                completed_at=datetime.now(timezone.utc),
            )
            if error or skipped:
                break

        status: str = "failure" if error else "skipped" if skipped else "success"
        self._update(
            WorkflowExecutionDbo,
            execution_id,
            status=status,
            error=error or skipped,
            completed_at=datetime.now(timezone.utc),
        )
        logger.info(f"Workflow {name} finished with {status}")
        self.event_logger.log_event(asset="workflow", action=status, log=error or skipped or "", context=context)
        return status, events

    def _fire(self, event: str, execution_id: int) -> None:
        """Queue the workflows triggered by an event, e.g. bundle_change from a refresh_bundle step."""
        try:
            self.enqueue_triggered(event, triggered_by=execution_id)
        except Exception as e:
            logger.error(f"Error queueing {event} workflows: {e}")

    def _latest_bundle_id(self) -> int | None:
        with self.database.Session() as session:
            return session.scalar(select(func.max(OpaBundleDbo.opa_bundle_id)))

    def _refresh_bundle(self, **kwargs) -> StepResult:
        """Fires bundle_change when a new bundle was generated, for steps with `when: bundle_change`."""
        before: int = self._latest_bundle_id() or 0
        BundleService.refresh_bundle(database=self.database, event_logger=self.event_logger, **kwargs)
        with self.database.Session() as session:
            new_bundles: list[OpaBundleDbo] = session.scalars(
                select(OpaBundleDbo).where(OpaBundleDbo.opa_bundle_id > before).order_by(OpaBundleDbo.opa_bundle_id)
            ).all()
            if not new_bundles:
                return StepResult(result="bundle unchanged")
            built: str = ", ".join(f"{bundle.e_tag} ({bundle.platform})" for bundle in new_bundles)
        return StepResult(result=f"new bundle {built}", event="bundle_change")

    def _clean_up_bundles(self) -> None:
        with self.database.Session.begin() as session:
            BundleService.clean_up_bundle_storage(session=session, event_logger=self.event_logger)

    def _clean_up_workflow_history(self) -> StepResult:
        """Deletes finished runs, and their steps, older than workflow.history_retention_hours."""
        hours: int = int(self.config.history_retention_hours)
        cutoff: datetime = datetime.now(timezone.utc) - timedelta(hours=hours)
        executions = WorkflowExecutionDbo
        with self.database.Session.begin() as session:
            # ids first, as MySQL cannot change a table in a statement that also selects from it
            ids: list[int] = session.scalars(
                select(executions.id).where(
                    executions.status.not_in(("queued", "running")),
                    func.coalesce(executions.completed_at, executions.created_at) < cutoff,
                )
            ).all()
            for start in range(0, len(ids), 1000):
                batch: list[int] = ids[start : start + 1000]
                # newer runs keep their row but lose the link to a deleted trigger run
                session.execute(
                    update(executions)
                    .where(executions.triggered_by_execution_id.in_(batch))
                    .values(triggered_by_execution_id=None)
                )
                session.execute(
                    delete(WorkflowStepExecutionDbo).where(WorkflowStepExecutionDbo.workflow_execution_id.in_(batch))
                )
                session.execute(delete(executions).where(executions.id.in_(batch)))
        logger.info(f"Deleted {len(ids)} workflow runs older than {hours} hours")
        return StepResult(result=f"deleted {len(ids)} runs older than {hours} hours")

    def _enqueue_downstream(self, name: str, execution_id: int) -> None:
        """Queue workflows triggered by this one succeeding, so a run in any process (e.g. a kubernetes Job) hands on to celery."""
        for downstream, workflow in self.workflows.items():
            trigger: dict = workflow["trigger"]
            if trigger["type"] == "workflow_success" and trigger["workflow"] == name:
                try:
                    self.enqueue(name=downstream, trigger_type="workflow_success", triggered_by=execution_id)
                except Exception as e:
                    # the upstream run itself succeeded; enqueue() already marked the downstream row failed
                    logger.error(f"Error queueing {downstream} after {name}: {e}")
