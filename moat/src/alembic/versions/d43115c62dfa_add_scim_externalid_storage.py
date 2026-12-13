"""add SCIM externalId storage

Revision ID: d43115c62dfa
Revises: 78b4964ff945
Create Date: 2026-12-12 00:19:56.994087+00:00

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "d43115c62dfa"
down_revision: Union[str, Sequence[str], None] = "78b4964ff945"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    dialect = op.get_bind().dialect.name
    if dialect == "postgresql":
        op.execute("DROP TRIGGER IF EXISTS record_principal_history ON principals")
        op.execute("DROP FUNCTION IF EXISTS record_principal_history()")
    elif dialect == "mysql":
        _drop_mysql_principal_history_triggers()
        _drop_mysql_group_history_triggers()

    tables = (
        "principals",
        "principals_history",
        "principal_groups",
        "principal_groups_history",
    )
    for table_name in tables:
        op.add_column(table_name, sa.Column("external_id", sa.Text()))

    if dialect == "postgresql":
        op.execute(
            """
            UPDATE principals SET external_id = scim_payload ->> 'externalId'
            WHERE scim_payload ->> 'externalId' IS NOT NULL
            """
        )
        op.execute(
            """
            UPDATE principals_history SET external_id = scim_payload ->> 'externalId'
            WHERE scim_payload ->> 'externalId' IS NOT NULL
            """
        )
        op.execute(
            """
            UPDATE principal_groups SET external_id = scim_payload ->> 'externalId'
            WHERE scim_payload ->> 'externalId' IS NOT NULL
            """
        )
        op.execute(
            """
            UPDATE principal_groups_history
            SET external_id = scim_payload ->> 'externalId'
            WHERE scim_payload ->> 'externalId' IS NOT NULL
            """
        )
        _create_postgresql_principal_history_trigger(include_external_id=True)
        _create_postgresql_group_history_trigger()
    elif dialect == "mysql":
        for table_name in (
            "principals",
            "principals_history",
            "principal_groups",
            "principal_groups_history",
        ):
            op.execute(
                f"""
                UPDATE {table_name}
                SET external_id = JSON_UNQUOTE(JSON_EXTRACT(scim_payload, '$.externalId'))
                WHERE JSON_CONTAINS_PATH(scim_payload, 'one', '$.externalId')
                """
            )
        _create_mysql_principal_history_triggers(include_external_id=True)
        _create_mysql_group_history_triggers()


def downgrade() -> None:
    dialect = op.get_bind().dialect.name
    if dialect == "postgresql":
        op.execute(
            "DROP TRIGGER IF EXISTS record_principal_group_history ON principal_groups"
        )
        op.execute("DROP FUNCTION IF EXISTS record_principal_group_history()")
        _create_postgresql_principal_history_trigger(include_external_id=False)
    elif dialect == "mysql":
        _drop_mysql_principal_history_triggers()
        _drop_mysql_group_history_triggers()
        _create_mysql_principal_history_triggers(include_external_id=False)

    for table_name in (
        "principal_groups_history",
        "principal_groups",
        "principals_history",
        "principals",
    ):
        op.drop_column(table_name, "external_id")


def _create_postgresql_principal_history_trigger(include_external_id: bool) -> None:
    op.execute("DROP TRIGGER IF EXISTS record_principal_history ON principals")
    op.execute("DROP FUNCTION IF EXISTS record_principal_history()")

    columns = [
        "principal_id",
        "fq_name",
        "first_name",
        "last_name",
        "user_name",
        "email",
        "trino_username",
        "entra_object_id",
        "redshift_username",
    ]
    if include_external_id:
        columns.append("external_id")
    columns.extend(
        [
            "source_type",
            "source_uid",
            "scim_payload",
            "entitlements",
            "ingestion_process_id",
            "active",
            "record_updated_date",
            "record_created_date",
        ]
    )
    column_sql = ", ".join(
        columns
        + ["history_id", "history_record_created_date", "history_change_operation"]
    )
    row_sql = ", ".join(f"row_data.{column}" for column in columns)

    op.execute(
        f"""
        CREATE FUNCTION record_principal_history()
        RETURNS TRIGGER
        LANGUAGE PLPGSQL
        AS $$
        DECLARE
            row_data principals%ROWTYPE;
            operation CHAR(1);
        BEGIN
            IF TG_OP = 'DELETE' THEN
                row_data := OLD;
                operation := 'D';
            ELSIF TG_OP = 'UPDATE' THEN
                row_data := NEW;
                operation := 'U';
            ELSE
                row_data := NEW;
                operation := 'I';
            END IF;
            INSERT INTO principals_history ({column_sql})
            VALUES ({row_sql}, gen_random_uuid(), now(), operation);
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


def _create_postgresql_group_history_trigger() -> None:
    op.execute(
        "DROP TRIGGER IF EXISTS record_principal_group_history ON principal_groups"
    )
    op.execute("DROP FUNCTION IF EXISTS record_principal_group_history()")
    op.execute(
        """
        CREATE FUNCTION record_principal_group_history()
        RETURNS TRIGGER
        LANGUAGE PLPGSQL
        AS $$
        DECLARE
            row_data principal_groups%ROWTYPE;
            operation CHAR(1);
        BEGIN
            IF TG_OP = 'DELETE' THEN
                row_data := OLD;
                operation := 'D';
            ELSIF TG_OP = 'UPDATE' THEN
                row_data := NEW;
                operation := 'U';
            ELSE
                row_data := NEW;
                operation := 'I';
            END IF;
            INSERT INTO principal_groups_history (
                principal_group_id, fq_name, members, source_type, source_uid,
                scim_payload, ingestion_process_id, active, record_updated_date,
                record_created_date, history_id, history_record_created_date,
                history_change_operation, external_id
            ) VALUES (
                row_data.principal_group_id, row_data.fq_name, NULL,
                row_data.source_type, row_data.source_uid, row_data.scim_payload,
                row_data.ingestion_process_id, row_data.active,
                row_data.record_updated_date, row_data.record_created_date,
                gen_random_uuid(), now(), operation, row_data.external_id
            );
            RETURN NULL;
        END;
        $$;
        """
    )
    op.execute(
        """
        CREATE TRIGGER record_principal_group_history
        AFTER INSERT OR UPDATE OR DELETE ON principal_groups
        FOR EACH ROW EXECUTE FUNCTION record_principal_group_history()
        """
    )


def _drop_mysql_principal_history_triggers() -> None:
    for operation in ("insert", "update", "delete"):
        op.execute(f"DROP TRIGGER IF EXISTS record_principal_history_{operation}")


def _create_mysql_principal_history_triggers(include_external_id: bool) -> None:
    external_column = ", external_id" if include_external_id else ""
    for operation, row, change in (
        ("insert", "NEW", "I"),
        ("update", "NEW", "U"),
        ("delete", "OLD", "D"),
    ):
        external_value = f", {row}.external_id" if include_external_id else ""
        op.execute(
            f"""
            CREATE TRIGGER record_principal_history_{operation}
            AFTER {operation.upper()} ON principals
            FOR EACH ROW
            INSERT INTO principals_history (
                principal_id, fq_name, first_name, last_name, user_name, email,
                trino_username, entra_object_id, redshift_username{external_column},
                source_type, source_uid, scim_payload, entitlements,
                ingestion_process_id, active, record_updated_date, record_created_date,
                history_id, history_record_created_date, history_change_operation
            ) VALUES (
                {row}.principal_id, {row}.fq_name, {row}.first_name, {row}.last_name,
                {row}.user_name, {row}.email, {row}.trino_username,
                {row}.entra_object_id, {row}.redshift_username{external_value},
                {row}.source_type, {row}.source_uid, {row}.scim_payload,
                {row}.entitlements, {row}.ingestion_process_id, {row}.active,
                {row}.record_updated_date, {row}.record_created_date,
                UUID(), NOW(), '{change}'
            )
            """
        )


def _drop_mysql_group_history_triggers() -> None:
    for operation in ("insert", "update", "delete"):
        op.execute(
            f"DROP TRIGGER IF EXISTS record_principal_groups_history_{operation}"
        )


def _create_mysql_group_history_triggers() -> None:
    for operation, row, change in (
        ("insert", "NEW", "I"),
        ("update", "NEW", "U"),
        ("delete", "OLD", "D"),
    ):
        op.execute(
            f"""
            CREATE TRIGGER record_principal_groups_history_{operation}
            AFTER {operation.upper()} ON principal_groups
            FOR EACH ROW
            INSERT INTO principal_groups_history (
                principal_group_id, fq_name, members, source_type, source_uid,
                scim_payload, ingestion_process_id, active, record_updated_date,
                record_created_date, history_id, history_record_created_date,
                history_change_operation, external_id
            ) VALUES (
                {row}.principal_group_id, {row}.fq_name, NULL, {row}.source_type,
                {row}.source_uid, {row}.scim_payload, {row}.ingestion_process_id,
                {row}.active, {row}.record_updated_date, {row}.record_created_date,
                UUID(), NOW(), '{change}', {row}.external_id
            )
            """
        )
