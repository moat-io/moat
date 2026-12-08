"""workflow execution lineage

Revision ID: 9d915981ae40
Revises: 02e24949c606
Create Date: 2026-12-08 03:39:02.656405+00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '9d915981ae40'
down_revision: Union[str, Sequence[str], None] = '02e24949c606'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    # the run whose success or event queued this one
    op.add_column(
        "workflow_executions",
        sa.Column("triggered_by_execution_id", sa.Integer(), sa.ForeignKey("workflow_executions.id"), nullable=True),
    )
    # what the step did, e.g. which bundle it built or evaluated
    op.add_column("workflow_step_executions", sa.Column("result", sa.String(length=1024), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("workflow_step_executions", "result")
    # mysql names the foreign key itself, so drop it by looking it up
    for foreign_key in sa.inspect(op.get_bind()).get_foreign_keys("workflow_executions"):
        if foreign_key["constrained_columns"] == ["triggered_by_execution_id"]:
            op.drop_constraint(foreign_key["name"], "workflow_executions", type_="foreignkey")
    op.drop_column("workflow_executions", "triggered_by_execution_id")
