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


def test_non_htmx_index_returns_shell_without_loading_definitions(
    flask_test_client: FlaskClient,
) -> None:
    from views.controllers import WorkflowsController

    with mock.patch.object(WorkflowsController, "get_definitions") as get_defs:
        response = flask_test_client.get("/workflows/")
    assert response.status_code == 200
    get_defs.assert_not_called()


def test_index_tolerates_malformed_workflow_config_entries(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    config = WorkflowConfig()
    config.workflows = {
        "partial_wf": {"trigger": {}, "steps": ["not-a-dict", {}, {"action": "refresh_bundle", "when": "x"}]},
        "null_wf": None,
        "target_wf": {"trigger": {"type": "bundle_change"}, "steps": [{"action": "evaluate_policy"}]},
    }
    with mock.patch.object(WorkflowConfig, "load", return_value=config):
        response = flask_test_client.get("/workflows/", headers={"HX-Request": "true"})
    assert response.status_code == 200
    page = response.get_data(as_text=True)
    assert "partial_wf" in page
    assert "new bundle" in page


def test_table_active_runs_refetch_steps_while_finished_runs_load_once(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    running_id = _add_run(database_empty, "refresh_bundle", "running")
    done_id = _add_run(database_empty, "evaluate_policy", "success")

    page = flask_test_client.get(
        "/workflows/table", headers={"HX-Request": "true"}
    ).get_data(as_text=True)
    assert (
        f'hx-get="/workflows/runs/{running_id}/steps"\n    hx-trigger="click"' in page
    )
    assert (
        f'hx-get="/workflows/runs/{done_id}/steps"\n    hx-trigger="click once"' in page
    )
