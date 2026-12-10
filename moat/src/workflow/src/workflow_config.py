import copy

from app_config import AppConfigModelBase

DEFAULT_WORKFLOWS: dict = {
    "refresh_bundle": {
        "trigger": {"type": "cron", "cron": "* * * * *"},
        "steps": [{"action": "refresh_bundle"}],
    },
    "clean_up_bundles": {
        "trigger": {"type": "cron", "cron": "0 * * * *"},
        "steps": [{"action": "clean_up_bundles"}],
    },
    "clean_up_workflow_history": {
        "trigger": {"type": "cron", "cron": "30 3 * * *"},
        "steps": [{"action": "clean_up_workflow_history"}],
    },
}


class WorkflowConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "workflow"
    # native: celery beat starts cron/interval workflows; kubernetes: render-cronjobs emits CronJobs that start them
    scheduler: str = "native"
    broker_url: str = "redis://localhost:6379/0"
    # finished runs older than this are deleted by the clean_up_workflow_history action
    history_retention_hours: int = 720
    # {name: {trigger: {type, ...}, steps: [{action, args}]}}, see config.yaml. Setting
    # workflow.workflows replaces these, so keep a refresh_bundle workflow when overriding
    workflows: dict = DEFAULT_WORKFLOWS

    def __init__(self) -> None:
        self.workflows = copy.deepcopy(DEFAULT_WORKFLOWS)
