"""drop roles policy_evaluator_result_id foreign key

The per-row check of this key made the first role mapping of 8M grants take ~20 minutes
instead of ~2. Role rows of revoked grants are deleted by RoleRepository.reconcile
(map_roles) instead of by ON DELETE CASCADE.

Revision ID: c5d82b5e224a
Revises: ea9d5300c181
Create Date: 2026-12-15 01:33:50.418571+00:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'c5d82b5e224a'
down_revision: Union[str, Sequence[str], None] = 'ea9d5300c181'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

RESULTS: str = "policy_evaluator_results"


def upgrade() -> None:
    """Upgrade schema."""
    # by inspection: the key's name differs between postgres and mysql
    for key in sa.inspect(op.get_bind()).get_foreign_keys("roles"):
        if key["referred_table"] == RESULTS:
            op.drop_constraint(key["name"], "roles", type_="foreignkey")


def downgrade() -> None:
    """Downgrade schema."""
    # rows of grants revoked since the upgrade would fail the key; NOT EXISTS is an anti join,
    # NOT IN over millions of ids is not
    op.execute(
        f"DELETE FROM roles WHERE NOT EXISTS "
        f"(SELECT 1 FROM {RESULTS} AS acl WHERE acl.id = roles.policy_evaluator_result_id)"
    )
    op.create_foreign_key(
        "roles_policy_evaluator_result_id_fkey",
        "roles",
        RESULTS,
        ["policy_evaluator_result_id"],
        ["id"],
        ondelete="CASCADE",
    )
