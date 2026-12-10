"""policy evaluator bundle and indexes, and workflow executions

Revision ID: 2d8939312db0
Revises: 1798218e5c6e
Create Date: 2026-12-10 08:56:58.000000+00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

import database.src.datetime_utc


# revision identifiers, used by Alembic.
revision: str = '2d8939312db0'
down_revision: Union[str, Sequence[str], None] = '1798218e5c6e'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


TABLE_NAME = "policy_evaluator_results"
TRIGRAM_COLUMNS = ["principal_fq_name", "resource_fq_name"]


def upgrade() -> None:
    """Upgrade schema."""
    _upgrade_policy_evaluator_results()
    _upgrade_workflows()


def _upgrade_policy_evaluator_results() -> None:
    # copied from opa_bundles rather than referenced, as old bundles are pruned
    op.add_column(TABLE_NAME, sa.Column("bundle_e_tag", sa.String(length=255), nullable=True))
    op.add_column(TABLE_NAME, sa.Column("bundle_policy_hash", sa.String(length=255), nullable=True))

    # ACL API default sort and newer_than filter; id matches its tie-break ordering
    op.create_index(
        f"ix_{TABLE_NAME}_record_created_date",
        TABLE_NAME,
        ["record_created_date", "id"],
    )
    # ACL API resource_prefix filter (LIKE 'prefix%'). Postgres needs pattern ops
    # for LIKE under a non-C collation; MySQL caps index keys at 3072 bytes
    op.create_index(
        f"ix_{TABLE_NAME}_resource_fq_name",
        TABLE_NAME,
        ["resource_fq_name"],
        postgresql_ops={"resource_fq_name": "varchar_pattern_ops"},
        mysql_length={"resource_fq_name": 255},
    )

    # ACL API search (ILIKE '%term%') can only use trigram indexes, which are Postgres-only
    if op.get_bind().dialect.name != "postgresql":
        return

    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    for column in TRIGRAM_COLUMNS:
        op.create_index(
            f"ix_{TABLE_NAME}_{column}_trgm",
            TABLE_NAME,
            [column],
            postgresql_using="gin",
            postgresql_ops={column: "gin_trgm_ops"},
        )


def _upgrade_workflows() -> None:
    op.create_table(
        "workflow_executions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("workflow_name", sa.String(length=255), nullable=True),
        sa.Column("trigger_type", sa.String(length=64), nullable=True),
        sa.Column("status", sa.String(length=50), nullable=True),
        sa.Column("error", sa.String(length=4096), nullable=True),
        sa.Column("created_at", database.src.datetime_utc.DateTimeUTC(timezone=True), nullable=True),
        sa.Column("started_at", database.src.datetime_utc.DateTimeUTC(timezone=True), nullable=True),
        sa.Column("completed_at", database.src.datetime_utc.DateTimeUTC(timezone=True), nullable=True),
        # the run whose success or event queued this one
        sa.Column("triggered_by_execution_id", sa.Integer(), nullable=True),
        sa.ForeignKeyConstraint(["triggered_by_execution_id"], ["workflow_executions.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_workflow_executions_workflow_name", "workflow_executions", ["workflow_name"]
    )
    op.create_index(
        "ix_workflow_executions_triggered_by_execution_id",
        "workflow_executions",
        ["triggered_by_execution_id"],
    )
    op.create_table(
        "workflow_step_executions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("workflow_execution_id", sa.Integer(), nullable=True),
        sa.Column("step_index", sa.Integer(), nullable=True),
        sa.Column("action", sa.String(length=100), nullable=True),
        sa.Column("status", sa.String(length=50), nullable=True),
        sa.Column("error", sa.String(length=4096), nullable=True),
        sa.Column("started_at", database.src.datetime_utc.DateTimeUTC(timezone=True), nullable=True),
        sa.Column("completed_at", database.src.datetime_utc.DateTimeUTC(timezone=True), nullable=True),
        # what the step did, e.g. which bundle it built or evaluated
        sa.Column("result", sa.String(length=1024), nullable=True),
        sa.ForeignKeyConstraint(["workflow_execution_id"], ["workflow_executions.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_workflow_step_executions_workflow_execution_id",
        "workflow_step_executions",
        ["workflow_execution_id"],
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table("workflow_step_executions")
    op.drop_table("workflow_executions")

    if op.get_bind().dialect.name == "postgresql":
        for column in TRIGRAM_COLUMNS:
            op.drop_index(f"ix_{TABLE_NAME}_{column}_trgm", table_name=TABLE_NAME)
        # pg_trgm is left installed as other objects may depend on it

    op.drop_index(f"ix_{TABLE_NAME}_resource_fq_name", table_name=TABLE_NAME)
    op.drop_index(f"ix_{TABLE_NAME}_record_created_date", table_name=TABLE_NAME)
    op.drop_column(TABLE_NAME, "bundle_policy_hash")
    op.drop_column(TABLE_NAME, "bundle_e_tag")
