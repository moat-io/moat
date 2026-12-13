import sys
from itertools import batched

import click
from database import Database
from events import EventLogger
from ingestor import IngestionController
from models import ObjectTypeEnum
from policy_evaluator import PolicyEvaluator
from policy_evaluator.src.policy_evaluator import FILTER_TABLES_ACTION
from policy_evaluator.src.policy_evaluator_config import PolicyEvaluatorConfig
from repositories import PolicyEvaluatorSnapshotRepository
from workflow import WorkflowRunner, render_cronjobs
from workflow.src.workflow_config import WorkflowConfig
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
def run_workflow(name: str, enqueue: bool):
    database: Database = Database()
    database.connect()
    workflow_runner: WorkflowRunner = WorkflowRunner(
        database=database, event_logger=EventLogger()
    )
    if enqueue:
        workflow_runner.enqueue(name=name, trigger_type="manual")
        return
    # non-zero exit so schedulers (e.g. kubernetes CronJobs) see the failure
    sys.exit(0 if workflow_runner.run(name=name) else 1)


@cli.command()
def map_acl_roles():
    role_mapper: RoleMapper = RoleMapper()
    role_mapper.map_roles()


@cli.group()
def policy_snapshots():
    """History of the policy evaluator's results for policy_evaluator.platform."""


def _snapshot_scope() -> tuple[Database, PolicyEvaluatorConfig, str]:
    database: Database = Database()
    database.connect()
    return database, PolicyEvaluatorConfig().load(), FILTER_TABLES_ACTION


@policy_snapshots.command("list")
def list_policy_snapshots():
    database, config, action = _snapshot_scope()
    with database.Session.begin() as session:
        state = PolicyEvaluatorSnapshotRepository.get_state(session, config.platform, action)
        for snapshot in PolicyEvaluatorSnapshotRepository.list_snapshots(
            session, config.platform, action
        ):
            flags: str = " ".join(
                flag
                for flag, on in (
                    ("active", state and snapshot.id == state.active_snapshot_id),
                    ("latest", state and snapshot.id == state.latest_snapshot_id),
                    ("pinned", state and state.pinned and snapshot.id == state.active_snapshot_id),
                )
                if on
            )
            click.echo(
                f"{snapshot.id}\t{snapshot.status}\t{snapshot.cardinality}\t"
                f"{snapshot.bundle_e_tag}\t{snapshot.record_created_date}\t{flags}"
            )


@policy_snapshots.command("diff")
@click.argument("from_snapshot_id", type=int)
@click.argument("to_snapshot_id", type=int)
@click.option("--details", is_flag=True, default=False, help="List the added and removed grants")
def diff_policy_snapshots(from_snapshot_id: int, to_snapshot_id: int, details: bool):
    database, _, _ = _snapshot_scope()
    with database.Session.begin() as session:
        diff = PolicyEvaluatorSnapshotRepository.diff(session, from_snapshot_id, to_snapshot_id)
        click.echo(
            f"added={len(diff.added)} removed={len(diff.removed)} unchanged={diff.unchanged_count}"
        )
        if not details:
            return
        for sign, grant_ids in (("+", diff.added), ("-", diff.removed)):
            for page in batched(grant_ids, 1000):
                for grant in PolicyEvaluatorSnapshotRepository.get_grants(session, page):
                    click.echo(f"{sign} {grant.principal_fq_name}\t{grant.resource_fq_name}")


def _activate(snapshot_id: int | None) -> None:
    database, config, action = _snapshot_scope()
    with database.Session.begin() as session:
        if snapshot_id is None:
            state = PolicyEvaluatorSnapshotRepository.get_state(session, config.platform, action)
            if state is None or state.latest_snapshot_id is None:
                raise click.ClickException(f"No snapshots for platform '{config.platform}'")
            snapshot_id = state.latest_snapshot_id
        PolicyEvaluator.apply_postgres_settings(session=session, config=config)
        added, removed = PolicyEvaluatorSnapshotRepository.activate(
            session, config.platform, action, snapshot_id
        )
    click.echo(f"Activated snapshot {snapshot_id}: added={added} removed={removed}")
    # role mappings follow the current grants
    RoleMapper().map_roles()


@policy_snapshots.command("rollback")
@click.argument("snapshot_id", type=int)
def rollback_policy_snapshot(snapshot_id: int):
    """Make a retained snapshot the current grants; later evaluations wait for promote."""
    _activate(snapshot_id)


@policy_snapshots.command("promote")
def promote_policy_snapshot():
    """Make the latest snapshot the current grants and resume applying evaluations."""
    _activate(None)


@policy_snapshots.command("gc")
def gc_policy_snapshots():
    """Expire snapshots beyond policy_evaluator.snapshot_retention and delete grants none references."""
    database, config, action = _snapshot_scope()
    with database.Session.begin() as session:
        expiry = PolicyEvaluatorSnapshotRepository.expire(
            session, config.platform, action, config.snapshot_retention
        )
    deleted: int = 0
    # short transactions: each batch holds the scope's lock only briefly
    for page in batched(expiry.unreferenced_grant_ids, 1000):
        with database.Session.begin() as session:
            count = PolicyEvaluatorSnapshotRepository.delete_grants(
                session, config.platform, action, list(page), expiry.latest_snapshot_id
            )
        if count is None:
            click.echo("A newer snapshot was stored meanwhile; run gc again")
            break
        deleted += count
    click.echo(f"Expired {expiry.expired} snapshots, deleted {deleted} unreferenced grants")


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
