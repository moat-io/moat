import sys

import click
from database import Database
from events import EventLogger
from ingestor import IngestionController
from models import ObjectTypeEnum
from policy_evaluator import PolicyEvaluator
from workflow import WorkflowRunner, render_cronjobs
from workflow.src.workflow_config import WorkflowConfig
from workflow.src.workflow_runner import TRIGGER_TYPES
from role_mapper import RoleMapper


@click.group()
def cli():
    pass


@cli.command()
@click.option("--connector-name", help="Connector type to ingest with")
@click.option(
    "--object-type",
    type=click.Choice([e.value for e in ObjectTypeEnum]),
    help="Type of object to ingest",
)
@click.option(
    "--platform",
    help="Name of the source platform, in case of multiple sources for the same object type",
)
@click.option(
    "--deactivate-omitted",
    is_flag=True,
    default=False,
    help="If set, the ingestion will deactivate objects that are omitted from the ingestion"
    "This should eb used when the source is a complete snapshot of the data",
)
def ingest(
    connector_name: str, object_type: str, platform: str, deactivate_omitted: bool
):
    ingestion_controller = IngestionController()
    ingestion_controller.ingest(
        connector_name=connector_name,
        platform=platform,
        object_type=ObjectTypeEnum(object_type),
        deactivate_omitted=deactivate_omitted,
    )


@cli.command()
def evaluate_policy():
    policy_evaluator: PolicyEvaluator = PolicyEvaluator()
    policy_evaluator.evaluate()


@cli.command()
@click.option("--name", required=True, help="Name of the workflow defined in config")
@click.option(
    "--enqueue",
    is_flag=True,
    default=False,
    help="Hand the run to a celery worker instead of running it in this process",
)
@click.option(
    "--trigger-type",
    type=click.Choice(list(TRIGGER_TYPES)),
    default="manual",
    show_default=True,
    help="Trigger source recorded on the workflow execution",
)
def run_workflow(name: str, enqueue: bool, trigger_type: str):
    database: Database = Database()
    database.connect()
    try:
        workflow_runner: WorkflowRunner = WorkflowRunner(
            database=database, event_logger=EventLogger()
        )
        if enqueue:
            workflow_runner.enqueue(name=name, trigger_type=trigger_type)
            return
        succeeded: bool = workflow_runner.run(name=name, trigger_type=trigger_type)
    finally:
        database.disconnect()
    # non-zero exit so schedulers (e.g. kubernetes CronJobs) see the failure
    sys.exit(0 if succeeded else 1)


@cli.command()
def map_acl_roles():
    role_mapper: RoleMapper = RoleMapper()
    role_mapper.map_roles()


@cli.command()
@click.option("--image", required=True, help="Moat image the CronJobs run, e.g. ghcr.io/moat-io/moat:0.21.0")
@click.option("--namespace", default="moat")
@click.option("--config-map", default="moat-api-config", help="ConfigMap holding config.yaml")
@click.option("--secret", default="env-secret", help="Secret loaded as environment variables")
@click.option(
    "--enqueue",
    is_flag=True,
    default=False,
    help="Have each CronJob enqueue the workflow onto Celery instead of running it in-process",
)
def render_workflow_cronjobs(
    image: str, namespace: str, config_map: str, secret: str, enqueue: bool
):
    """Print CronJob manifests for cron-triggered workflows (workflow.scheduler: kubernetes)."""
    click.echo(
        render_cronjobs(
            workflows=WorkflowConfig().load().workflows or {},
            image=image,
            namespace=namespace,
            config_map=config_map,
            secret=secret,
            enqueue=enqueue,
        )
    )

if __name__ == "__main__":
    cli()
