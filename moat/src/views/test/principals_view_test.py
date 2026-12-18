from database import Database
from flask.testing import FlaskClient
from models import PrincipalDbo


def test_principal_detail_does_not_reinitialise_flowbite(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    with database_empty.Session.begin() as session:
        principal: PrincipalDbo = PrincipalDbo()
        principal.fq_name = "detail_user"
        principal.first_name = "Detail"
        principal.last_name = "User"
        principal.user_name = "detail_user"
        principal.email = "detail_user@mail.com"
        principal.source_type = "test"
        principal.external_id = "external-detail-user"
        principal.source_uid = "moat-detail-user"
        principal.trino_username = "trino-detail-user"
        principal.entra_object_id = "entra-detail-user"
        principal.redshift_username = "redshift-detail-user"
        session.add(principal)
        session.flush()
        principal_id: int = principal.principal_id

    response = flask_test_client.get(
        f"/principals/{principal_id}/detail", headers={"HX-Request": "true"}
    )

    assert response.status_code == 200
    response_text = response.get_data(as_text=True)
    assert "detail_user@mail.com" in response_text
    assert "User name" in response_text
    assert "External ID" in response_text
    assert "external-detail-user" in response_text
    assert "Moat user ID" in response_text
    assert "moat-detail-user" in response_text
    assert "Trino username" in response_text
    assert "trino-detail-user" in response_text
    assert "Entra object ID" in response_text
    assert "entra-detail-user" in response_text
    assert "Redshift username" in response_text
    assert "redshift-detail-user" in response_text
    assert "Record details" in response_text
    assert "Created" in response_text
    assert "Updated" in response_text
    assert 'class="full-timestamp" data-time="' in response_text
    assert 'class="timeago" data-time="' in response_text
    # re-running Flowbite replaces the open drawer, losing its backdrop and outside-click close
    assert "HX-Trigger-After-Swap" not in response.headers


def test_principal_detail_omits_null_identity_fields(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    with database_empty.Session.begin() as session:
        principal: PrincipalDbo = PrincipalDbo()
        principal.fq_name = "detail_user"
        principal.first_name = "Detail"
        principal.last_name = "User"
        principal.user_name = "detail_user"
        principal.source_type = "test"
        session.add(principal)
        session.flush()
        principal_id: int = principal.principal_id

    response = flask_test_client.get(
        f"/principals/{principal_id}/detail", headers={"HX-Request": "true"}
    )

    assert response.status_code == 200
    response_text = response.get_data(as_text=True)
    assert "Trino username" not in response_text
    assert "Entra object ID" not in response_text
    assert "Redshift username" not in response_text
