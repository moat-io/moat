"""merge roles and workflow migrations

Revision ID: aeb1561ae9ae
Revises: 1798218e5c6e, 9d915981ae40
Create Date: 2026-12-10 01:28:09.452582+00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'aeb1561ae9ae'
down_revision: Union[str, Sequence[str], None] = ('1798218e5c6e', '9d915981ae40')
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    pass


def downgrade() -> None:
    """Downgrade schema."""
    pass
