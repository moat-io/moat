from flask.testing import FlaskClient

from database import Database
from models import (
    OpaBundleDbo,
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorResultDbo,
    PolicyEvaluatorSnapshotDbo,
    PolicyEvaluatorStateDbo,
)
from repositories import PolicyEvaluatorResultRepository

PLATFORM = "etags-view-platform"
HTMX = {"HX-Request": "true"}


def _merge(database: Database, grants: list[tuple[str, str]], e_tag: str) -> int:
    with database.Session.begin() as session:
        return PolicyEvaluatorResultRepository.merge_results(
            session=session,
            platform=PLATFORM,
            action="FilterTables",
            grants=grants,
            opa_bundle=OpaBundleDbo(e_tag=e_tag, policy_hash="hash"),
        ).snapshot_id


def _delete_scope(database: Database) -> None:
    with database.Session.begin() as session:
        for dbo in (
            PolicyEvaluatorResultDbo,
            PolicyEvaluatorGrantDbo,
            PolicyEvaluatorSnapshotDbo,
            PolicyEvaluatorStateDbo,
        ):
            session.query(dbo).filter(dbo.platform == PLATFORM).delete(synchronize_session=False)


def test_etags_index_without_snapshots(flask_test_client: FlaskClient) -> None:
    response = flask_test_client.get("/etags/", headers=HTMX)

    assert response.status_code == 200
    assert b"ETag Comparison" in response.data
    assert b"No snapshots yet" in response.data


def test_etags_compare_defaults_to_latest_change_and_pages(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    first = _merge(database_empty, [("etags/alice", "cat.sch.kept"), ("etags/bob", "cat.sch.revoked")], "etag-one")
    second = _merge(
        database_empty,
        [("etags/alice", "cat.sch.kept")] + [(f"etags/new-{n}", "cat.sch.granted") for n in range(3)],
        "etag-two",
    )

    # the page compares the previous evaluation with the latest
    page = flask_test_client.get("/etags/", headers=HTMX)
    assert page.status_code == 200
    assert b"etag-one" in page.data and b"etag-two" in page.data
    assert b"etags/new-0" in page.data
    assert b"etags/bob" not in page.data

    removed = flask_test_client.get(
        f"/etags/compare?from_id={first}&to_id={second}&change=removed", headers=HTMX
    )
    assert removed.status_code == 200
    assert b"etags/bob" in removed.data
    assert b"etags/new-0" not in removed.data
    assert removed.headers["HX-Push-Url"].startswith("/etags/?")

    second_page = flask_test_client.get(
        f"/etags/compare?from_id={first}&to_id={second}&page_size=2&page_number=1", headers=HTMX
    )
    # pages follow grant ids, whose order among one run's inserts is not defined
    assert sum(f"etags/new-{n}".encode() in second_page.data for n in range(3)) == 1
    assert b"3 - 3" in second_page.data

    # reverse direction
    reverse = flask_test_client.get(f"/etags/compare?from_id={second}&to_id={first}", headers=HTMX)
    assert b"etags/bob" in reverse.data

    with database_empty.Session.begin() as session:
        session.get(PolicyEvaluatorSnapshotDbo, first).status = "expired"
    expired = flask_test_client.get(f"/etags/compare?from_id={first}&to_id={second}", headers=HTMX)
    assert expired.status_code == 200
    assert b"has expired" in expired.data

    _delete_scope(database_empty)


def test_etags_compare_rejects_bad_query(flask_test_client: FlaskClient) -> None:
    response = flask_test_client.get("/etags/compare?change=sideways", headers=HTMX)

    assert response.status_code == 400
