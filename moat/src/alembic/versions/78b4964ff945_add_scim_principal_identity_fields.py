"""add SCIM principal identity fields

Revision ID: 78b4964ff945
Revises: 2d8939312db0
Create Date: 2026-12-11 23:32:52.375729+00:00

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "78b4964ff945"
down_revision: Union[str, Sequence[str], None] = "2d8939312db0"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    dialect = op.get_bind().dialect.name
    if dialect == "mysql":
        _drop_mysql_principal_history_triggers()

    for table_name in ("principals", "principals_history"):
        op.add_column(table_name, sa.Column("trino_username", sa.String(length=255)))
        op.add_column(table_name, sa.Column("entra_object_id", sa.String(length=255)))
        op.add_column(table_name, sa.Column("redshift_username", sa.String(length=255)))

    if dialect == "postgresql":
        _create_postgresql_principal_history_trigger()
    elif dialect == "mysql":
        _create_mysql_principal_history_triggers(include_scim_fields=True)


def downgrade() -> None:
    dialect = op.get_bind().dialect.name
    if dialect == "postgresql":
        op.execute("DROP TRIGGER IF EXISTS record_principal_history ON principals")
        op.execute("DROP FUNCTION IF EXISTS record_principal_history()")
    elif dialect == "mysql":
        _drop_mysql_principal_history_triggers()

    for table_name in ("principals_history", "principals"):
        op.drop_column(table_name, "redshift_username")
        op.drop_column(table_name, "entra_object_id")
        op.drop_column(table_name, "trino_username")

    if dialect == "postgresql":
        op.execute(
            """
            CREATE TRIGGER record_principal_history
            AFTER INSERT OR UPDATE OR DELETE ON principals
            FOR EACH ROW EXECUTE FUNCTION record_history()
            """
        )
    elif dialect == "mysql":
        _create_mysql_principal_history_triggers(include_scim_fields=False)


def _create_postgresql_principal_history_trigger() -> None:
    op.execute("DROP TRIGGER IF EXISTS record_principal_history ON principals")
    op.execute(
        """
        CREATE OR REPLACE FUNCTION record_principal_history()
        RETURNS TRIGGER
        LANGUAGE PLPGSQL
        AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                INSERT INTO principals_history (
                    principal_id, fq_name, first_name, last_name, user_name, email,
                    trino_username, entra_object_id, redshift_username,
                    source_type, source_uid, scim_payload, entitlements,
                    ingestion_process_id, active, record_updated_date,
                    record_created_date, history_id, history_record_created_date,
                    history_change_operation
                ) VALUES (
                    OLD.principal_id, OLD.fq_name, OLD.first_name, OLD.last_name,
                    OLD.user_name, OLD.email, OLD.trino_username, OLD.entra_object_id,
                    OLD.redshift_username, OLD.source_type, OLD.source_uid,
                    OLD.scim_payload, OLD.entitlements, OLD.ingestion_process_id,
                    OLD.active, OLD.record_updated_date, OLD.record_created_date,
                    gen_random_uuid(), now(), 'D'
                );
            ELSIF TG_OP = 'UPDATE' THEN
                INSERT INTO principals_history (
                    principal_id, fq_name, first_name, last_name, user_name, email,
                    trino_username, entra_object_id, redshift_username,
                    source_type, source_uid, scim_payload, entitlements,
                    ingestion_process_id, active, record_updated_date,
                    record_created_date, history_id, history_record_created_date,
                    history_change_operation
                ) VALUES (
                    NEW.principal_id, NEW.fq_name, NEW.first_name, NEW.last_name,
                    NEW.user_name, NEW.email, NEW.trino_username, NEW.entra_object_id,
                    NEW.redshift_username, NEW.source_type, NEW.source_uid,
                    NEW.scim_payload, NEW.entitlements, NEW.ingestion_process_id,
                    NEW.active, NEW.record_updated_date, NEW.record_created_date,
                    gen_random_uuid(), now(), 'U'
                );
            ELSIF TG_OP = 'INSERT' THEN
                INSERT INTO principals_history (
                    principal_id, fq_name, first_name, last_name, user_name, email,
                    trino_username, entra_object_id, redshift_username,
                    source_type, source_uid, scim_payload, entitlements,
                    ingestion_process_id, active, record_updated_date,
                    record_created_date, history_id, history_record_created_date,
                    history_change_operation
                ) VALUES (
                    NEW.principal_id, NEW.fq_name, NEW.first_name, NEW.last_name,
                    NEW.user_name, NEW.email, NEW.trino_username, NEW.entra_object_id,
                    NEW.redshift_username, NEW.source_type, NEW.source_uid,
                    NEW.scim_payload, NEW.entitlements, NEW.ingestion_process_id,
                    NEW.active, NEW.record_updated_date, NEW.record_created_date,
                    gen_random_uuid(), now(), 'I'
                );
            END IF;
            RETURN NULL;
        END;
        $$;
        """
    )
    op.execute(
        """
        CREATE TRIGGER record_principal_history
        AFTER INSERT OR UPDATE OR DELETE ON principals
        FOR EACH ROW EXECUTE FUNCTION record_principal_history()
        """
    )


def _drop_mysql_principal_history_triggers() -> None:
    for operation in ("insert", "update", "delete"):
        op.execute(f"DROP TRIGGER IF EXISTS record_principal_history_{operation}")


def _create_mysql_principal_history_triggers(include_scim_fields: bool) -> None:
    scim_columns = (
        "trino_username, entra_object_id, redshift_username, "
        if include_scim_fields
        else ""
    )
    new_scim_values = (
        "NEW.trino_username, NEW.entra_object_id, NEW.redshift_username, "
        if include_scim_fields
        else ""
    )
    old_scim_values = (
        "OLD.trino_username, OLD.entra_object_id, OLD.redshift_username, "
        if include_scim_fields
        else ""
    )

    for operation, row, change in (
        ("insert", "NEW", "I"),
        ("update", "NEW", "U"),
        ("delete", "OLD", "D"),
    ):
        values = new_scim_values if row == "NEW" else old_scim_values
        op.execute(
            f"""
            CREATE TRIGGER record_principal_history_{operation}
            AFTER {operation.upper()} ON principals
            FOR EACH ROW
            INSERT INTO principals_history (
                principal_id, fq_name, first_name, last_name, user_name, email,
                {scim_columns}source_type, source_uid, scim_payload, entitlements,
                ingestion_process_id, active, record_updated_date, record_created_date,
                history_id, history_record_created_date, history_change_operation
            ) VALUES (
                {row}.principal_id, {row}.fq_name, {row}.first_name, {row}.last_name,
                {row}.user_name, {row}.email, {values}{row}.source_type, {row}.source_uid,
                {row}.scim_payload, {row}.entitlements, {row}.ingestion_process_id,
                {row}.active, {row}.record_updated_date, {row}.record_created_date,
                UUID(), NOW(), '{change}'
            )
            """
        )
