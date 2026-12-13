"""policy evaluator grants store, snapshots and state; results hold only current grants

Revision ID: 7ab53f5a1b04
Revises: 2d8939312db0
Create Date: 2026-12-11 10:00:00.000000+00:00

"""
import hashlib
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from pyroaring import BitMap
from sqlalchemy.dialects import mysql

import database.src.datetime_utc


# revision identifiers, used by Alembic.
revision: str = '7ab53f5a1b04'
down_revision: Union[str, Sequence[str], None] = '2d8939312db0'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

RESULTS = "policy_evaluator_results"
GRANTS = "policy_evaluator_grants"
SNAPSHOTS = "policy_evaluator_snapshots"
STATE = "policy_evaluator_state"
SNAPSHOT_FORMAT_VERSION = 1
NAME_COLUMNS = ["platform", "action", "principal_fq_name", "resource_fq_name"]


def _metadata_columns() -> list[sa.Column]:
    return [
        sa.Column(
            "record_updated_date",
            database.src.datetime_utc.DateTimeUTC(timezone=True),
            server_default=sa.text("now()"),
            nullable=True,
        ),
        sa.Column(
            "record_created_date",
            database.src.datetime_utc.DateTimeUTC(timezone=True),
            server_default=sa.text("now()"),
            nullable=True,
        ),
    ]


def _grant_key_sql(dialect: str) -> str:
    """SQL twin of models.grant_key (sha256 of the names joined by \\x1f)."""
    names = ", ".join(f"COALESCE({c}, '')" for c in NAME_COLUMNS)
    if dialect == "mysql":
        return f"SHA2(CONCAT_WS(CHAR(31 USING utf8mb4), {names}), 256)"
    return f"encode(sha256(convert_to(concat_ws(chr(31), {names}), 'UTF8')), 'hex')"


def upgrade() -> None:
    """Upgrade schema."""
    bind = op.get_bind()
    dialect: str = bind.dialect.name

    op.create_table(
        GRANTS,
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("grant_key", sa.String(length=64), nullable=False),
        sa.Column("platform", sa.String(length=100), nullable=True),
        sa.Column("action", sa.String(length=100), nullable=True),
        sa.Column("principal_fq_name", sa.String(length=512), nullable=True),
        sa.Column("resource_fq_name", sa.String(length=512), nullable=True),
        sa.Column("bundle_e_tag", sa.String(length=255), nullable=True),
        sa.Column("bundle_policy_hash", sa.String(length=255), nullable=True),
        *_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )

    # every existing row, revoked ones too, keeping ids so role mappings stay valid
    op.execute(
        f"""
        INSERT INTO {GRANTS} (id, grant_key, platform, action, principal_fq_name,
            resource_fq_name, bundle_e_tag, bundle_policy_hash,
            record_created_date, record_updated_date)
        SELECT id, {_grant_key_sql(dialect)}, platform, action, principal_fq_name,
            resource_fq_name, bundle_e_tag, bundle_policy_hash,
            record_created_date, record_updated_date
        FROM {RESULTS}
        """
    )
    # after the copy: fails if the old table held duplicate grants
    op.create_unique_constraint(f"uq_{GRANTS}_grant_key", GRANTS, ["grant_key"])
    # garbage collection scans a scope's ids
    op.create_index(f"ix_{GRANTS}_scope", GRANTS, ["platform", "action", "id"])
    if dialect == "postgresql":
        # explicit ids don't advance the serial's sequence (InnoDB's counter does advance)
        op.execute(
            f"SELECT setval(pg_get_serial_sequence('{GRANTS}', 'id'), "
            f"COALESCE((SELECT MAX(id) FROM {GRANTS}), 0) + 1, false)"
        )

    # results keep only current grants (role mappings of revoked rows cascade)
    op.execute(f"DELETE FROM {RESULTS} WHERE active IS NOT TRUE")
    op.drop_column(RESULTS, "active")
    if dialect == "postgresql":
        op.alter_column(RESULTS, "id", server_default=None)
        op.execute(f"DROP SEQUENCE IF EXISTS {RESULTS}_id_seq")
    else:
        _alter_results_id_mysql(autoincrement=False)
    op.create_foreign_key(f"fk_{RESULTS}_grant", RESULTS, GRANTS, ["id"], ["id"])

    snapshots = op.create_table(
        SNAPSHOTS,
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("platform", sa.String(length=100), nullable=False),
        sa.Column("action", sa.String(length=100), nullable=False),
        sa.Column("bundle_e_tag", sa.String(length=255), nullable=True),
        sa.Column("bundle_policy_hash", sa.String(length=255), nullable=True),
        sa.Column(
            "membership",
            sa.LargeBinary().with_variant(mysql.LONGBLOB(), "mysql"),
            nullable=True,
        ),
        sa.Column("cardinality", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("format_version", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        *_metadata_columns(),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(f"ix_{SNAPSHOTS}_scope", SNAPSHOTS, ["platform", "action", "id"])
    state = op.create_table(
        STATE,
        sa.Column("platform", sa.String(length=100), nullable=False),
        sa.Column("action", sa.String(length=100), nullable=False),
        sa.Column("active_snapshot_id", sa.Integer(), nullable=True),
        sa.Column("latest_snapshot_id", sa.Integer(), nullable=True),
        sa.Column("pinned", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.PrimaryKeyConstraint("platform", "action"),
    )

    # the current grants become each scope's first snapshot; older history no longer exists
    scopes = bind.execute(
        sa.text(
            f"SELECT DISTINCT platform, action FROM {RESULTS} "
            "WHERE platform IS NOT NULL AND action IS NOT NULL"
        )
    ).all()
    for platform, action in scopes:
        bitmap = BitMap(
            bind.execute(
                sa.text(f"SELECT id FROM {RESULTS} WHERE platform = :p AND action = :a"),
                {"p": platform, "a": action},
            ).scalars()
        )
        membership: bytes = bitmap.serialize()
        snapshot_id = bind.execute(
            snapshots.insert().values(
                platform=platform,
                action=action,
                membership=membership,
                cardinality=len(bitmap),
                checksum=hashlib.sha256(membership).hexdigest(),
                format_version=SNAPSHOT_FORMAT_VERSION,
                status="committed",
            )
        ).inserted_primary_key[0]
        bind.execute(
            state.insert().values(
                platform=platform,
                action=action,
                active_snapshot_id=snapshot_id,
                latest_snapshot_id=snapshot_id,
                pinned=False,
            )
        )


def _alter_results_id_mysql(autoincrement: bool) -> None:
    """
    MySQL refuses to MODIFY a column a foreign key points at (error 1833), and
    roles.policy_evaluator_result_id points at results.id - so that key is dropped
    around the change and re-created as it was.
    """
    role_keys: list[dict] = [
        key
        for key in sa.inspect(op.get_bind()).get_foreign_keys("roles")
        if key["referred_table"] == RESULTS
    ]
    for key in role_keys:
        op.drop_constraint(key["name"], "roles", type_="foreignkey")
    op.alter_column(
        RESULTS, "id", existing_type=sa.Integer(), autoincrement=autoincrement, existing_nullable=False
    )
    for key in role_keys:
        op.create_foreign_key(
            key["name"],
            "roles",
            RESULTS,
            key["constrained_columns"],
            key["referred_columns"],
            ondelete=key["options"].get("ondelete"),
        )


def downgrade() -> None:
    """Downgrade schema; snapshot history is lost and revoked grants return as inactive rows."""
    dialect: str = op.get_bind().dialect.name

    op.drop_index(f"ix_{SNAPSHOTS}_scope", table_name=SNAPSHOTS)
    op.drop_table(STATE)
    op.drop_table(SNAPSHOTS)

    op.drop_constraint(f"fk_{RESULTS}_grant", RESULTS, type_="foreignkey")
    op.add_column(
        RESULTS, sa.Column("active", sa.Boolean(), server_default=sa.text("true"), nullable=True)
    )
    op.execute(
        f"""
        INSERT INTO {RESULTS} (id, principal_fq_name, resource_fq_name, platform, action,
            bundle_e_tag, bundle_policy_hash, active, record_created_date, record_updated_date)
        SELECT g.id, g.principal_fq_name, g.resource_fq_name, g.platform, g.action,
            g.bundle_e_tag, g.bundle_policy_hash, false, g.record_created_date, g.record_updated_date
        FROM {GRANTS} g
        WHERE NOT EXISTS (SELECT 1 FROM {RESULTS} r WHERE r.id = g.id)
        """
    )
    if dialect == "postgresql":
        op.execute(f"CREATE SEQUENCE {RESULTS}_id_seq OWNED BY {RESULTS}.id")
        op.execute(
            f"SELECT setval('{RESULTS}_id_seq', COALESCE((SELECT MAX(id) FROM {RESULTS}), 0) + 1, false)"
        )
        op.alter_column(RESULTS, "id", server_default=sa.text(f"nextval('{RESULTS}_id_seq')"))
    else:
        _alter_results_id_mysql(autoincrement=True)

    op.drop_index(f"ix_{GRANTS}_scope", table_name=GRANTS)
    op.drop_table(GRANTS)
