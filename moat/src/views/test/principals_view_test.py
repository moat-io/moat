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
        session.add(principal)
        session.flush()
        principal_id: int = principal.principal_id

    response = flask_test_client.get(
        f"/principals/{principal_id}/detail", headers={"HX-Request": "true"}
    )

    assert response.status_code == 200
    assert "detail_user@mail.com" in response.get_data(as_text=True)
    # re-running Flowbite replaces the open drawer, losing its backdrop and outside-click close
    assert "HX-Trigger-After-Swap" not in response.headers
