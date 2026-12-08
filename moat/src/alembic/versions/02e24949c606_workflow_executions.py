"""workflow executions

Revision ID: 02e24949c606
Revises: 6230b1d831f6
Create Date: 2026-11-20 01:58:32.124621+00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

import database.src.datetime_utc


# revision identifiers, used by Alembic.
revision: str = '02e24949c606'
down_revision: Union[str, Sequence[str], None] = '6230b1d831f6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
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
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_workflow_executions_workflow_name", "workflow_executions", ["workflow_name"]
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
