import functools

from celery import Celery
from celery.schedules import crontab
from database import Database
from events import EventLogger

from .workflow_config import WorkflowConfig

RUN_TASK_NAME: str = "workflow.run"


def to_crontab(cron: str) -> crontab:
    minute, hour, day_of_month, month_of_year, day_of_week = cron.split()
    return crontab(
        minute=minute,
        hour=hour,
        day_of_month=day_of_month,
        month_of_year=month_of_year,
        day_of_week=day_of_week,
    )


def build_beat_schedule(config: WorkflowConfig) -> dict:
    if config.scheduler != "native":
        return {}

    schedule: dict = {}
    for name, workflow in (config.workflows or {}).items():
        trigger: dict = workflow["trigger"]
        if trigger["type"] == "cron":
            run_every = to_crontab(trigger["cron"])
        elif trigger["type"] == "interval":
            run_every = float(trigger["interval_s"])
        else:
            continue
        schedule[f"workflow:{name}"] = {
            "task": RUN_TASK_NAME,
            "schedule": run_every,
            "args": (name, trigger["type"]),
        }
    return schedule


workflow_config: WorkflowConfig = WorkflowConfig().load()
celery_app: Celery = Celery("moat", broker=workflow_config.broker_url)
celery_app.conf.beat_schedule = build_beat_schedule(workflow_config)
# a crashed celery worker leaves the task on the queue rather than losing the run
celery_app.conf.task_acks_late = True


@functools.cache
def _runner():
    from .workflow_runner import WorkflowRunner  # runner imports this module

    database: Database = Database()
    database.connect()
    return WorkflowRunner(database=database, event_logger=EventLogger())


@celery_app.task(name=RUN_TASK_NAME)
def run_workflow(name: str, trigger_type: str, execution_id: int | None = None) -> bool:
    return _runner().run(name=name, trigger_type=trigger_type, execution_id=execution_id)
