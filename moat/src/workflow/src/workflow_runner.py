from datetime import datetime, timezone
from typing import Callable

from app_logger import Logger, get_logger
from database import Database
from events import EventLogger
from ingestor import IngestionController
from models import ObjectTypeEnum, WorkflowExecutionDbo, WorkflowStepExecutionDbo
from policy_evaluator import PolicyEvaluator
from services.bundle import BundleService
from sqlalchemy import update
from .celery_app import RUN_TASK_NAME, celery_app, to_crontab
from .workflow_config import WorkflowConfig

logger: Logger = get_logger("workflow")

TRIGGER_TYPES: tuple[str, ...] = ("cron", "interval", "bundle_change", "manual", "workflow_success")


class WorkflowRunner:
    """
    Runs config-defined workflows. A workflow's trigger starts it, then its steps run
    in order; the first failing step stops the run. Each execution and step is recorded
    in workflow_executions / workflow_step_executions.
    """

    def __init__(self, database: Database, event_logger: EventLogger):
        self.database: Database = database
        self.event_logger: EventLogger = event_logger
        self.actions: dict[str, Callable[..., None]] = {
            "ingest": lambda object_type, **kwargs: IngestionController().ingest(
                object_type=ObjectTypeEnum(object_type), **kwargs
            ),
            "refresh_bundle": lambda **kwargs: BundleService.refresh_bundle(
                database=database, event_logger=event_logger, **kwargs
            ),
            "evaluate_policy": lambda: PolicyEvaluator().evaluate(),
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
            for step in workflow["steps"]:
                if step.get("action") not in self.actions:
                    raise ValueError(
                        f"Workflow {name!r}: unknown action {step.get('action')!r}, expected one of {list(self.actions)}"
                    )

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

    def enqueue(self, name: str, trigger_type: str) -> int:
        """Record a queued execution and hand it to a celery worker."""
        self._check_name(name)
        execution_id: int = self._add(
            WorkflowExecutionDbo(
                workflow_name=name,
                trigger_type=trigger_type,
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

    def enqueue_triggered(self, trigger_type: str) -> None:
        for name, workflow in self.workflows.items():
            if workflow["trigger"]["type"] == trigger_type:
                self.enqueue(name=name, trigger_type=trigger_type)

    def run(self, name: str, trigger_type: str = "manual", execution_id: int | None = None) -> bool:
        self._check_name(name)
        now: datetime = datetime.now(timezone.utc)
        if execution_id is None:
            # started directly (beat, CLI) rather than through enqueue()
            execution_id = self._add(
                WorkflowExecutionDbo(workflow_name=name, trigger_type=trigger_type, created_at=now)
            )
        self._update(WorkflowExecutionDbo, execution_id, status="running", started_at=now)

        logger.info(f"Starting workflow {name} (execution {execution_id})")
        context: dict = {"workflow": name, "execution_id": execution_id}
        self.event_logger.log_event(asset="workflow", action="start", context=context)

        error: str | None = None
        for index, step in enumerate(self.workflows[name]["steps"]):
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
                self.actions[step["action"]](**(step.get("args") or {}))
            except Exception as e:
                error = f"step {index} ({step['action']}): {e}"[:4096]
                logger.error(f"Workflow {name} failed at {error}")

            self._update(
                WorkflowStepExecutionDbo,
                step_id,
                status="failure" if error else "success",
                error=error,
                completed_at=datetime.now(timezone.utc),
            )
            if error:
                break

        status: str = "failure" if error else "success"
        self._update(
            WorkflowExecutionDbo,
            execution_id,
            status=status,
            error=error,
            completed_at=datetime.now(timezone.utc),
        )
        logger.info(f"Workflow {name} finished with {status}")
        self.event_logger.log_event(asset="workflow", action=status, log=error or "", context=context)
        if error is None:
            self._enqueue_downstream(name)
        return error is None

    def _enqueue_downstream(self, name: str) -> None:
        """Queue workflows triggered by this one succeeding, so a run in any process (e.g. a kubernetes Job) hands on to celery."""
        for downstream, workflow in self.workflows.items():
            trigger: dict = workflow["trigger"]
            if trigger["type"] == "workflow_success" and trigger["workflow"] == name:
                try:
                    self.enqueue(name=downstream, trigger_type="workflow_success")
                except Exception as e:
                    # the upstream run itself succeeded; enqueue() already marked the downstream row failed
                    logger.error(f"Error queueing {downstream} after {name}: {e}")
