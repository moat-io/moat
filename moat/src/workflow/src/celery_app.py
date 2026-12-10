import functools

from app_logger import Logger, get_logger
from celery import Celery
from celery.schedules import ParseException, crontab
from database import Database
from events import EventLogger

from .workflow_config import WorkflowConfig

logger: Logger = get_logger("workflow.celery")

RUN_TASK_NAME: str = "workflow.run"


def to_crontab(cron: str) -> crontab:
    if not isinstance(cron, str):
        raise ValueError(f"Expected a 5-field cron string, got {cron!r}")
    parts: list[str] = cron.split()
    if len(parts) != 5:
        raise ValueError(f"Expected 5 cron fields, got {len(parts)} in {cron!r}")
    minute, hour, day_of_month, month_of_year, day_of_week = parts
    try:
        return crontab(
            minute=minute,
            hour=hour,
            day_of_month=day_of_month,
            month_of_year=month_of_year,
            day_of_week=day_of_week,
        )
    except (ParseException, TypeError, ValueError) as e:
        raise ValueError(str(e)) from e


def build_beat_schedule(config: WorkflowConfig) -> dict:
    if config.scheduler != "native":
        logger.info(
            f"Workflow scheduler is {config.scheduler!r}; native Celery beat schedule is empty"
        )
        return {}

    schedule: dict = {}
    for name, workflow in (config.workflows or {}).items():
        if not isinstance(workflow, dict):
            raise ValueError(f"Workflow {name!r}: definition must be a mapping")
        trigger: dict = workflow.get("trigger") or {}
        if not isinstance(trigger, dict):
            raise ValueError(f"Workflow {name!r}: trigger must be a mapping")
        trigger_type: str | None = trigger.get("type")
        if trigger_type == "cron":
            run_every = to_crontab(trigger.get("cron", ""))
        elif trigger_type == "interval":
            interval_s = float(trigger["interval_s"])
            if interval_s <= 0:
                raise ValueError(
                    f"Workflow {name!r}: interval trigger needs interval_s > 0"
                )
            run_every = interval_s
        else:
            continue
        schedule[f"workflow:{name}"] = {
            "task": RUN_TASK_NAME,
            "schedule": run_every,
            "args": (name, trigger_type),
        }
    logger.info(
        f"Configured Celery beat schedule with {len(schedule)} workflow(s): {sorted(schedule)}"
    )
    return schedule


workflow_config: WorkflowConfig = WorkflowConfig().load()
celery_app: Celery = Celery("moat", broker=workflow_config.broker_url)
try:
    celery_app.conf.beat_schedule = build_beat_schedule(workflow_config)
except Exception as e:
    # Avoid crashing unrelated Flask/CLI imports on a config typo; WorkflowRunner.validate()
    # still raises a descriptive ValueError when starting workflows.
    logger.error(f"Failed to build Celery beat schedule from workflow config: {e}")
    celery_app.conf.beat_schedule = {}
# a crashed celery worker leaves the task on the queue rather than losing the run
celery_app.conf.task_acks_late = True


@functools.cache
def _runner():
    from .workflow_runner import WorkflowRunner  # runner imports this module

    logger.info("Initialising cached WorkflowRunner for Celery worker")
    database: Database = Database()
    database.connect()
    return WorkflowRunner(database=database, event_logger=EventLogger())


@celery_app.task(name=RUN_TASK_NAME)
def run_workflow(name: str, trigger_type: str, execution_id: int | None = None) -> bool:
    logger.info(
        f"Received Celery workflow task for {name!r} (trigger={trigger_type!r}, execution_id={execution_id})"
    )
    succeeded: bool = _runner().run(
        name=name, trigger_type=trigger_type, execution_id=execution_id
    )
    logger.info(
        f"Completed Celery workflow task for {name!r} (execution_id={execution_id}, succeeded={succeeded})"
    )
    return succeeded
