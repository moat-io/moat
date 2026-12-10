from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

from app_logger import Logger, get_logger
from database import Database
from events import EventLogger
from ingestor import IngestionController
from models import ObjectTypeEnum, OpaBundleDbo
from policy_evaluator import PolicyEvaluator
from repositories import BundleRepository, WorkflowExecutionRepository
from services.bundle import BundleService

from .celery_app import RUN_TASK_NAME, celery_app, to_crontab
from .workflow_config import WorkflowConfig

logger: Logger = get_logger("workflow")

TRIGGER_TYPES: tuple[str, ...] = (
    "cron",
    "interval",
    "bundle_change",
    "manual",
    "workflow_success",
)
TERMINAL_STATUSES: tuple[str, ...] = ("success", "skipped", "failure")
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
            "ingest": lambda object_type, **kwargs: IngestionController(
                database=self.database
            ).ingest(object_type=ObjectTypeEnum(object_type), **kwargs),
            "refresh_bundle": self._refresh_bundle,
            "clean_up_bundles": self._clean_up_bundles,
            "clean_up_workflow_history": self._clean_up_workflow_history,
            "evaluate_policy": lambda: StepResult(
                result=PolicyEvaluator(database=self.database).evaluate()
            ),
        }
        self.config: WorkflowConfig = WorkflowConfig().load()
        self.workflows: dict = (
            self.config.workflows if self.config.workflows is not None else {}
        )
        self.validate()

    def validate(self) -> None:
        # fail at startup rather than mid-run on a typo in config
        if self.config.scheduler not in ("native", "kubernetes"):
            raise ValueError("workflow.scheduler must be 'native' or 'kubernetes'")
        try:
            retention_hours: int = int(self.config.history_retention_hours)
        except (TypeError, ValueError) as e:
            raise ValueError(
                f"workflow.history_retention_hours must be an integer >= 0: {e}"
            ) from e
        if retention_hours < 0:
            raise ValueError("workflow.history_retention_hours must be >= 0")

        if not isinstance(self.workflows, dict):
            raise ValueError("workflow.workflows must be a mapping")

        for name, workflow in self.workflows.items():
            if not isinstance(workflow, dict):
                raise ValueError(f"Workflow {name!r}: definition must be a mapping")
            trigger = workflow.get("trigger")
            if not isinstance(trigger, dict) or trigger.get("type") not in TRIGGER_TYPES:
                raise ValueError(
                    f"Workflow {name!r}: trigger type must be one of {TRIGGER_TYPES}"
                )
            if trigger["type"] == "cron":
                try:
                    to_crontab(trigger.get("cron", ""))
                except ValueError as e:
                    raise ValueError(
                        f"Workflow {name!r}: invalid cron {trigger.get('cron')!r}: {e}"
                    ) from e
            if trigger["type"] == "interval":
                if self.config.scheduler == "kubernetes":
                    raise ValueError(
                        f"Workflow {name!r}: interval triggers need the native scheduler, use cron"
                    )
                try:
                    interval_s: float = float(trigger.get("interval_s", 0))
                except (TypeError, ValueError) as e:
                    raise ValueError(
                        f"Workflow {name!r}: interval trigger needs numeric interval_s > 0"
                    ) from e
                if interval_s <= 0:
                    raise ValueError(
                        f"Workflow {name!r}: interval trigger needs interval_s > 0"
                    )
            if (
                trigger["type"] == "workflow_success"
                and trigger.get("workflow") not in self.workflows
            ):
                raise ValueError(
                    f"Workflow {name!r}: workflow_success trigger names unknown workflow {trigger.get('workflow')!r}"
                )
            steps = workflow.get("steps")
            if not isinstance(steps, list) or not steps:
                raise ValueError(f"Workflow {name!r}: no steps defined")
            earlier_events: set[str] = set()
            for step in steps:
                if not isinstance(step, dict):
                    raise ValueError(f"Workflow {name!r}: each step must be a mapping")
                if step.get("action") not in self.actions:
                    raise ValueError(
                        f"Workflow {name!r}: unknown action {step.get('action')!r}, expected one of {list(self.actions)}"
                    )
                if step.get("args") is not None and not isinstance(step.get("args"), dict):
                    raise ValueError(
                        f"Workflow {name!r}: step {step['action']!r} args must be a mapping"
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
                    raise ValueError(
                        f"Workflow {name!r}: workflow_success triggers form a cycle"
                    )
                seen.add(current)
                current = upstream[current]

    def _check_name(self, name: str) -> None:
        if name not in self.workflows:
            raise ValueError(
                f"Unknown workflow {name!r}, expected one of {list(self.workflows)}"
            )

    def _queued_execution_id(self, name: str) -> int | None:
        cutoff: datetime = datetime.now(timezone.utc) - QUEUED_EXPIRY
        with self.database.Session() as session:
            return WorkflowExecutionRepository.get_active_queued_execution_id(
                session=session, workflow_name=name, created_after=cutoff
            )

    def _create_execution(
        self, name: str, trigger_type: str, triggered_by: int | None = None
    ) -> int:
        with self.database.Session.begin() as session:
            execution = WorkflowExecutionRepository.create_execution(
                session=session,
                workflow_name=name,
                trigger_type=trigger_type,
                triggered_by_execution_id=triggered_by,
                status="queued",
                created_at=datetime.now(timezone.utc),
            )
            return execution.id

    def _update_execution(self, execution_id: int, **values) -> None:
        with self.database.Session.begin() as session:
            WorkflowExecutionRepository.update_execution(
                session=session, execution_id=execution_id, **values
            )

    def _create_step(self, execution_id: int, step_index: int, action: str, **values) -> int:
        with self.database.Session.begin() as session:
            step = WorkflowExecutionRepository.create_step_execution(
                session=session,
                workflow_execution_id=execution_id,
                step_index=step_index,
                action=action,
                **values,
            )
            return step.id

    def _update_step(self, step_id: int, **values) -> None:
        with self.database.Session.begin() as session:
            WorkflowExecutionRepository.update_step_execution(
                session=session, step_id=step_id, **values
            )

    def _fail_if_non_terminal(self, execution_id: int, reason: str) -> None:
        try:
            with self.database.Session.begin() as session:
                execution = WorkflowExecutionRepository.get_execution_by_id(
                    session=session, execution_id=execution_id
                )
                if execution is not None and execution.status not in TERMINAL_STATUSES:
                    WorkflowExecutionRepository.update_execution(
                        session=session,
                        execution_id=execution_id,
                        status="failure",
                        error=reason[:4096],
                        completed_at=datetime.now(timezone.utc),
                    )
        except Exception as cleanup_error:
            logger.warning(
                f"Could not mark interrupted workflow execution {execution_id} as failed: {cleanup_error}"
            )

    def enqueue(
        self, name: str, trigger_type: str, triggered_by: int | None = None
    ) -> int:
        """Record a queued execution and hand it to a celery worker, unless one is already queued."""
        self._check_name(name)
        queued_id: int | None = self._queued_execution_id(name)
        if queued_id is not None:
            logger.info(f"Workflow {name} is already queued (execution {queued_id})")
            return queued_id
        execution_id: int = self._create_execution(
            name=name, trigger_type=trigger_type, triggered_by=triggered_by
        )
        try:
            celery_app.send_task(RUN_TASK_NAME, args=(name, trigger_type, execution_id))
        except Exception as e:
            # otherwise the row would sit in "queued" forever
            self._update_execution(
                execution_id,
                status="failure",
                error=str(e)[:4096],
                completed_at=datetime.now(timezone.utc),
            )
            raise
        logger.info(f"Queued workflow {name} (execution {execution_id})")
        return execution_id

    def enqueue_triggered(
        self, trigger_type: str, triggered_by: int | None = None
    ) -> None:
        for name, workflow in self.workflows.items():
            if workflow["trigger"]["type"] == trigger_type:
                self.enqueue(
                    name=name, trigger_type=trigger_type, triggered_by=triggered_by
                )

    def _prepare_execution(self, name: str, execution_id: int) -> str | None:
        """
        Validate an existing execution under the workflow lock before running its steps.
        Returns the terminal status if already completed, or None when ready to run.
        """
        with self.database.Session.begin() as session:
            execution = WorkflowExecutionRepository.get_execution_by_id(
                session=session, execution_id=execution_id
            )
            if execution is None:
                raise ValueError(f"Unknown workflow execution {execution_id}")
            if execution.status in TERMINAL_STATUSES:
                logger.info(
                    f"Workflow {name} (execution {execution_id}) already finished with "
                    f"{execution.status!r}; skipping redelivered run"
                )
                return execution.status
            if execution.status == "running":
                deleted_steps: int = (
                    WorkflowExecutionRepository.delete_steps_for_execution(
                        session=session, execution_id=execution_id
                    )
                )
                logger.warning(
                    f"Recovering redelivered workflow {name} (execution {execution_id}); "
                    f"cleared {deleted_steps} partial step(s) from previous attempt"
                )
        return None

    def run(
        self, name: str, trigger_type: str = "manual", execution_id: int | None = None
    ) -> bool:
        """Runs the workflow once the lock is free; False if a step failed."""
        self._check_name(name)
        created_inline: bool = False
        if execution_id is None:
            # started directly (beat, CLI) rather than through enqueue()
            queued_id: int | None = self._queued_execution_id(name)
            if queued_id is not None:
                logger.info(
                    f"Workflow {name} is already queued (execution {queued_id}), not starting another"
                )
                return True
            execution_id = self._create_execution(name=name, trigger_type=trigger_type)
            created_inline = True

        try:
            with WorkflowExecutionRepository.workflow_lock(self.database, name):
                if not created_inline:
                    existing_terminal_status: str | None = self._prepare_execution(
                        name=name, execution_id=execution_id
                    )
                    if existing_terminal_status is not None:
                        return existing_terminal_status != "failure"
                status, events = self._run_steps(name, execution_id)
        except BaseException as e:
            # Inline runs have no Celery task carrying execution_id; leaving the row "queued"
            # would block new runs of this workflow until QUEUED_EXPIRY (6 hours).
            if created_inline:
                self._fail_if_non_terminal(
                    execution_id, f"aborted before completion: {e}"
                )
            raise

        # after the lock, so the next run can start while these are queued
        if status == "success":
            self._enqueue_downstream(name, execution_id)
        for event in events:
            self._fire(event, execution_id)
        return status != "failure"

    def _run_steps(self, name: str, execution_id: int) -> tuple[str, list[str]]:
        """The run's status and the events its steps fired."""
        self._update_execution(
            execution_id,
            status="running",
            error=None,
            started_at=datetime.now(timezone.utc),
            completed_at=None,
        )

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
                now = datetime.now(timezone.utc)
                self._create_step(
                    execution_id=execution_id,
                    step_index=index,
                    action=step["action"],
                    status="skipped",
                    error=skipped,
                    started_at=now,
                    completed_at=now,
                )
                break
            step_id: int = self._create_step(
                execution_id=execution_id,
                step_index=index,
                action=step["action"],
                status="running",
                started_at=datetime.now(timezone.utc),
            )
            try:
                logger.info(
                    f"Workflow {name}: running step {index} ({step['action']})"
                )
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
                logger.exception(f"Workflow {name} failed at {error}")
            except BaseException as e:
                interrupted = f"step {index} ({step['action']}) interrupted: {e}"[:4096]
                now = datetime.now(timezone.utc)
                try:
                    self._update_step(
                        step_id, status="failure", error=interrupted, completed_at=now
                    )
                except Exception:
                    pass
                self._fail_if_non_terminal(execution_id, interrupted)
                raise

            self._update_step(
                step_id,
                status="failure" if error else "skipped" if skipped else "success",
                error=error or skipped,
                result=outcome.result[:1024] if outcome and outcome.result else None,
                completed_at=datetime.now(timezone.utc),
            )
            if error or skipped:
                break

        status: str = "failure" if error else "skipped" if skipped else "success"
        self._update_execution(
            execution_id,
            status=status,
            error=error or skipped,
            completed_at=datetime.now(timezone.utc),
        )
        logger.info(f"Workflow {name} finished with {status}")
        self.event_logger.log_event(
            asset="workflow",
            action=status,
            log=error or skipped or "",
            context=context,
        )
        return status, events

    def _fire(self, event: str, execution_id: int) -> None:
        """Queue the workflows triggered by an event, e.g. bundle_change from a refresh_bundle step."""
        try:
            self.enqueue_triggered(event, triggered_by=execution_id)
        except Exception as e:
            logger.exception(f"Error queueing {event} workflows: {e}")

    def _refresh_bundle(self, **kwargs) -> StepResult:
        """Fires bundle_change when a new bundle was generated, for steps with `when: bundle_change`."""
        platform: str | None = kwargs.get("platform")
        with self.database.Session() as session:
            before: int = (
                BundleRepository.get_latest_bundle_id(
                    session=session, platform=platform
                )
                or 0
            )
        BundleService.refresh_bundle(
            database=self.database, event_logger=self.event_logger, **kwargs
        )
        with self.database.Session() as session:
            new_bundles: list[OpaBundleDbo] = BundleRepository.get_bundles_after_id(
                session=session, after_bundle_id=before, platform=platform
            )
            if not new_bundles:
                return StepResult(result="bundle unchanged")
            built: str = ", ".join(
                f"{bundle.e_tag} ({bundle.platform})" for bundle in new_bundles
            )
        return StepResult(result=f"new bundle {built}", event="bundle_change")

    def _clean_up_bundles(self) -> None:
        with self.database.Session.begin() as session:
            BundleService.clean_up_bundle_storage(
                session=session, event_logger=self.event_logger
            )

    def _clean_up_workflow_history(self) -> StepResult:
        """Deletes finished runs, and their steps, older than workflow.history_retention_hours."""
        hours: int = int(self.config.history_retention_hours)
        cutoff: datetime = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.database.Session.begin() as session:
            deleted_count: int = WorkflowExecutionRepository.delete_finished_before(
                session=session, cutoff=cutoff
            )
        logger.info(f"Deleted {deleted_count} workflow runs older than {hours} hours")
        return StepResult(result=f"deleted {deleted_count} runs older than {hours} hours")

    def _enqueue_downstream(self, name: str, execution_id: int) -> None:
        """Queue workflows triggered by this one succeeding, so a run in any process (e.g. a kubernetes Job) hands on to celery."""
        for downstream, workflow in self.workflows.items():
            trigger: dict = workflow["trigger"]
            if trigger["type"] == "workflow_success" and trigger["workflow"] == name:
                try:
                    self.enqueue(
                        name=downstream,
                        trigger_type="workflow_success",
                        triggered_by=execution_id,
                    )
                except Exception as e:
                    # the upstream run itself succeeded; enqueue() already marked the downstream row failed
                    logger.exception(f"Error queueing {downstream} after {name}: {e}")
