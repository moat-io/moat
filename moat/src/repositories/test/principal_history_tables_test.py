import re
from models.src import (
    PrincipalDbo,
    PrincipalGroupDbo,
    PrincipalAttributeDbo,
    PrincipalHistoryDbo,
    PrincipalAttributeHistoryDbo,
    PrincipalGroupHistoryDbo,
)
from database import Database


def test_principal_history_table(database_empty: Database) -> None:
    with database_empty.Session.begin() as session:
        # Create a principal
        principal = PrincipalDbo()
        principal.fq_name = "test.principal"
        principal.first_name = "Test"
        principal.last_name = "User"
        principal.user_name = "testuser"
        principal.email = "test@example.com"
        principal.external_id = "source-user-id"
        principal.source_type = "test_source"
        principal.source_uid = "test_uid"
        principal.entitlements = ["test_entitlement"]
        session.add(principal)

        # Get the ID for later use
        session.flush()
        principal_id = principal.principal_id
        session.commit()

    # Verify the history tables have the insert records
    with database_empty.Session.begin() as session:
        principals_history = (
            session.query(PrincipalHistoryDbo)
            .filter(PrincipalHistoryDbo.principal_id == principal_id)
            .all()
        )

        assert len(principals_history) == 1
        # UUID with hyphens (8-4-4-4-12 format, 36 chars total)
        assert re.match(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            str(principals_history[0].history_id),
        )
        assert principals_history[0].history_change_operation == "I"  # Insert operation
        assert principals_history[0].fq_name == "test.principal"
        assert principals_history[0].first_name == "Test"
        assert principals_history[0].last_name == "User"
        assert principals_history[0].user_name == "testuser"
        assert principals_history[0].email == "test@example.com"
        assert principals_history[0].external_id == "source-user-id"

    # Update the principal
    with database_empty.Session.begin() as session:
        # Update the principal
        principal = (
            session.query(PrincipalDbo).filter_by(principal_id=principal_id).one()
        )
        principal.first_name = "Updated"
        principal.last_name = "Name"
        principal.email = "updated@example.com"
        principal.external_id = "updated-source-user-id"
        session.commit()

    # Verify the history tables have the update records
    with database_empty.Session.begin() as session:
        # Check principals_history
        principals_history = (
            session.query(PrincipalHistoryDbo)
            .filter(PrincipalHistoryDbo.principal_id == principal_id)
            .order_by(PrincipalHistoryDbo.history_record_created_date)
            .all()
        )

        assert len(principals_history) == 2
        assert principals_history[1].history_change_operation == "U"  # Update operation
        assert principals_history[1].fq_name == "test.principal"
        assert principals_history[1].first_name == "Updated"
        assert principals_history[1].last_name == "Name"
        assert principals_history[1].email == "updated@example.com"
        assert principals_history[1].external_id == "updated-source-user-id"

    # Delete the principal
    with database_empty.Session.begin() as session:
        # Delete the principal
        principal = (
            session.query(PrincipalDbo).filter_by(principal_id=principal_id).one()
        )
        session.delete(principal)
        session.commit()

    # Verify the history tables have the delete records
    with database_empty.Session.begin() as session:
        # Check principals_history
        principals_history = (
            session.query(PrincipalHistoryDbo)
            .filter(PrincipalHistoryDbo.principal_id == principal_id)
            .order_by(PrincipalHistoryDbo.history_record_created_date)
            .all()
        )

        assert len(principals_history) == 3
        assert principals_history[2].history_change_operation == "D"  # Delete operation
        assert principals_history[2].fq_name == "test.principal"
        assert principals_history[2].external_id == "updated-source-user-id"


def test_principal_group_history_records_external_id(
    database_empty: Database,
) -> None:
    with database_empty.Session.begin() as session:
        group = PrincipalGroupDbo(
            fq_name="test.group",
            source_type="scim",
            source_uid="moat-group-id",
            external_id="source-group-id",
            scim_payload={"externalId": "source-group-id"},
        )
        session.add(group)
        session.flush()
        group_id = group.principal_group_id
        session.commit()

    with database_empty.Session.begin() as session:
        history = (
            session.query(PrincipalGroupHistoryDbo)
            .filter(PrincipalGroupHistoryDbo.principal_group_id == group_id)
            .one()
        )
        assert history.history_change_operation == "I"
        assert history.external_id == "source-group-id"

        group = (
            session.query(PrincipalGroupDbo)
            .filter_by(principal_group_id=group_id)
            .one()
        )
        group.external_id = "updated-source-group-id"
        session.commit()

    with database_empty.Session.begin() as session:
        history = (
            session.query(PrincipalGroupHistoryDbo)
            .filter(PrincipalGroupHistoryDbo.principal_group_id == group_id)
            .order_by(PrincipalGroupHistoryDbo.history_record_created_date)
            .all()
        )
        assert len(history) == 2
        assert history[1].history_change_operation == "U"
        assert history[1].external_id == "updated-source-group-id"

        group = (
            session.query(PrincipalGroupDbo)
            .filter_by(principal_group_id=group_id)
            .one()
        )
        session.delete(group)
        session.commit()

    with database_empty.Session.begin() as session:
        history = (
            session.query(PrincipalGroupHistoryDbo)
            .filter(PrincipalGroupHistoryDbo.principal_group_id == group_id)
            .order_by(PrincipalGroupHistoryDbo.history_record_created_date)
            .all()
        )
        assert len(history) == 3
        assert history[2].history_change_operation == "D"
        assert history[2].external_id == "updated-source-group-id"
