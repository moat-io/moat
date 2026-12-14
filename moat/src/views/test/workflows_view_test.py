from datetime import datetime, timedelta, timezone
from unittest import mock

from flask.testing import FlaskClient

from database import Database
from models import WorkflowExecutionDbo, WorkflowStepExecutionDbo
from workflow.src.workflow_config import WorkflowConfig

WORKFLOWS: dict = {
    "refresh_bundle": {"trigger": {"type": "interval", "interval_s": 30}, "steps": [{"action": "refresh_bundle"}]},
    "evaluate_policy": {"trigger": {"type": "bundle_change"}, "steps": [{"action": "evaluate_policy"}]},
}


def _add_run(
    database: Database,
    name: str,
    status: str,
    error: str | None = None,
    triggered_by: int | None = None,
    result: str | None = None,
) -> int:
    started = datetime.now(timezone.utc)
    with database.Session.begin() as session:
        execution = WorkflowExecutionDbo(
            workflow_name=name,
            trigger_type="interval",
            status=status,
            error=error,
            triggered_by_execution_id=triggered_by,
            created_at=started,
            started_at=started,
            completed_at=started + timedelta(seconds=2),
        )
        session.add(execution)
        session.flush()
        session.add(
            WorkflowStepExecutionDbo(
                workflow_execution_id=execution.id, step_index=0, action=name, status=status, result=result
            )
        )
        return execution.id


def test_index_lists_configured_workflows_with_last_run(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    _add_run(database_empty, "refresh_bundle", "skipped", "step 0 (refresh_bundle): bundle unchanged")
    config = WorkflowConfig()
    config.workflows = WORKFLOWS
    with mock.patch.object(WorkflowConfig, "load", return_value=config):
        response = flask_test_client.get("/workflows/", headers={"HX-Request": "true"})

    assert response.status_code == 200
    page = response.get_data(as_text=True)
    assert "Admin" in page
    assert "interval (every 30s)" in page
    assert "bundle_change" in page
    assert "skipped" in page
    assert "never" in page  # evaluate_policy has not run
    assert "moat-skeleton" in page
    assert "workflows-page-size" in page


def test_table_shows_runs_newest_first_and_filters(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    _add_run(database_empty, "refresh_bundle", "success")
    _add_run(database_empty, "evaluate_policy", "failure", "step 0 (evaluate_policy): boom")

    response = flask_test_client.get("/workflows/table", headers={"HX-Request": "true"})
    page = response.get_data(as_text=True)
    assert response.status_code == 200
    assert page.index("evaluate_policy") < page.index("refresh_bundle")
    assert "boom" in page
    assert "2.0s" in page
    assert "workflows-page-size" in page

    filtered = flask_test_client.get(
        "/workflows/table?search_term=failure", headers={"HX-Request": "true"}
    ).get_data(as_text=True)
    assert "boom" in filtered
    assert ">refresh_bundle<" not in filtered


def test_table_links_a_run_to_the_run_and_bundle_that_triggered_it(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    refresh_id = _add_run(database_empty, "refresh_bundle", "success", result="new bundle etag-1 (trino)")
    _add_run(
        database_empty,
        "evaluate_policy",
        "success",
        triggered_by=refresh_id,
        result="bundle etag-1: 37 grants (inserted=37, reactivated=0, deactivated=0)",
    )

    page = flask_test_client.get("/workflows/table", headers={"HX-Request": "true"}).get_data(as_text=True)
    assert f"← #{refresh_id}" in page
    # steps are not in the run list, only behind each run
    assert "new bundle etag-1 (trino)" not in page
    assert f"/workflows/runs/{refresh_id}/steps" in page

    steps = flask_test_client.get(
        f"/workflows/runs/{refresh_id}/steps", headers={"HX-Request": "true"}
    ).get_data(as_text=True)
    assert "refresh_bundle" in steps
    assert "new bundle etag-1 (trino)" in steps
    assert "bundle etag-1: 37 grants" not in steps



def test_table_filters_by_status_and_run_id(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    ok_id = _add_run(database_empty, "status_ok", "success")
    _add_run(database_empty, "status_bad", "failure", "boom")
    _add_run(database_empty, "status_skip", "skipped", "nothing to do")

    by_status = flask_test_client.get(
        "/workflows/table?search_term=status_&status=failure&status=skipped",
        headers={"HX-Request": "true"},
    )
    page = by_status.get_data(as_text=True)
    assert ">status_bad<" in page and ">status_skip<" in page
    assert ">status_ok<" not in page
    assert "status=failure&status=skipped" in by_status.headers["HX-Push-Url"]

    by_id = flask_test_client.get(
        f"/workflows/table?search_term=%23{ok_id}", headers={"HX-Request": "true"}
    ).get_data(as_text=True)
    assert ">status_ok<" in by_id
    assert ">status_bad<" not in by_id


def test_table_refreshes_every_two_minutes_without_pushing_history(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    idle = flask_test_client.get(
        "/workflows/table?search_term=poll_running", headers={"HX-Request": "true"}
    ).get_data(as_text=True)
    assert 'hx-trigger="every 120s"' in idle
    assert "No runs match these filters" in idle

    # a run in flight no longer speeds the refresh up
    _add_run(database_empty, "poll_running", "running")
    polled = flask_test_client.get(
        "/workflows/table?search_term=poll_running",
        headers={"HX-Request": "true", "X-Moat-Poll": "true"},
    )
    assert 'hx-trigger="every 120s"' in polled.get_data(as_text=True)
    assert "HX-Push-Url" not in polled.headers
