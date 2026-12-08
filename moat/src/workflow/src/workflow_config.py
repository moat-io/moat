from app_config import AppConfigModelBase


class WorkflowConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "workflow"
    # native: celery beat starts cron/interval workflows; kubernetes: render-cronjobs emits CronJobs that start them
    scheduler: str = "native"
    broker_url: str = "redis://localhost:6379/0"
    # {name: {trigger: {type, ...}, steps: [{action, args}]}}, see config.yaml. Setting
    # workflow.workflows replaces these, so keep a refresh_bundle workflow when overriding
    workflows: dict = {
        "refresh_bundle": {
            "trigger": {"type": "cron", "cron": "* * * * *"},
            "steps": [{"action": "refresh_bundle"}],
        },
        "clean_up_bundles": {
            "trigger": {"type": "cron", "cron": "0 * * * *"},
            "steps": [{"action": "clean_up_bundles"}],
        },
    }
