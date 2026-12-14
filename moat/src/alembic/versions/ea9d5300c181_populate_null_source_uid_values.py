"""populate null source uid values

Revision ID: ea9d5300c181
Revises: 7ab53f5a1b04
Create Date: 2026-12-14 03:19:04.792136+00:00

"""
from typing import Sequence, Union
from uuid import uuid4

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'ea9d5300c181'
down_revision: Union[str, Sequence[str], None] = '7ab53f5a1b04'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    connection = op.get_bind()

    for table_name, primary_key in (
        ("principals", "principal_id"),
        ("principal_groups", "principal_group_id"),
    ):
        table = sa.table(
            table_name,
            sa.column(primary_key, sa.Integer),
            sa.column("source_uid", sa.String),
        )
        row_ids = connection.execute(
            sa.select(table.c[primary_key]).where(table.c.source_uid.is_(None))
        ).scalars().all()
        if row_ids:
            connection.execute(
                sa.update(table)
                .where(table.c[primary_key] == sa.bindparam("_source_uid_row_id"))
                .values(source_uid=sa.bindparam("_source_uid_value")),
                [
                    {"_source_uid_row_id": row_id, "_source_uid_value": str(uuid4())}
                    for row_id in row_ids
                ],
            )


def downgrade() -> None:
    # Generated identifiers cannot be distinguished from identifiers that
    # were already present, so they cannot be safely removed.
    pass
