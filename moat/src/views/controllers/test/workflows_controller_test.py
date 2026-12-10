from datetime import datetime, timedelta, timezone
from unittest import mock

from database import Database
from repositories import WorkflowExecutionRepository
from views.controllers import WorkflowsController
from workflow.src.workflow_config import WorkflowConfig


def test_get_definitions_returns_configured_workflows_with_latest_execution(
    database_empty: Database,
) -> None:
    config = WorkflowConfig()
    config.workflows = {
        "refresh_bundle": {
            "trigger": {"type": "interval", "interval_s": 30},
            "steps": [
                {"action": "refresh_bundle"},
                {"action": "evaluate_policy", "when": "bundle_change"},
            ],
        },
        "nightly_sync": {
            "trigger": {"type": "cron", "cron": "0 2 * * *"},
            "steps": [{"action": "clean_up_bundles"}],
        },
    }

    with database_empty.Session.begin() as session:
        WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="refresh_bundle",
            trigger_type="interval",
            status="skipped",
        )
        latest_refresh = WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="refresh_bundle",
            trigger_type="interval",
            status="success",
        )
        latest_refresh_id = latest_refresh.id

    with mock.patch.object(WorkflowConfig, "load", return_value=config):
        with database_empty.Session.begin() as session:
            definitions = WorkflowsController.get_definitions(session=session)
            assert len(definitions) == 2
            assert definitions[0]["name"] == "refresh_bundle"
            assert definitions[0]["trigger"] == "interval (every 30s)"
            assert definitions[0]["steps"] == [
                "refresh_bundle",
                "evaluate_policy if bundle_change",
            ]
            assert definitions[0]["latest"].id == latest_refresh_id
            assert definitions[1]["name"] == "nightly_sync"
            assert definitions[1]["trigger"] == "cron (0 2 * * *)"
            assert definitions[1]["latest"] is None


def test_get_executions_paginated_and_get_steps_compute_durations(
    database_empty: Database,
) -> None:
    # whole seconds, as MySQL DATETIME columns drop fractions
    started = datetime.now(timezone.utc).replace(microsecond=0)
    with database_empty.Session.begin() as session:
        execution = WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="controller_test_wf",
            trigger_type="manual",
            status="success",
            created_at=started,
        )
        WorkflowExecutionRepository.update_execution(
            session=session,
            execution_id=execution.id,
            started_at=started,
            completed_at=started + timedelta(seconds=3),
        )
        WorkflowExecutionRepository.create_step_execution(
            session=session,
            workflow_execution_id=execution.id,
            step_index=0,
            action="refresh_bundle",
            status="success",
            result="new bundle abc (trino)",
            started_at=started,
            completed_at=started + timedelta(seconds=1),
        )
        WorkflowExecutionRepository.create_step_execution(
            session=session,
            workflow_execution_id=execution.id,
            step_index=1,
            action="evaluate_policy",
            status="running",
            started_at=started + timedelta(seconds=1),
            completed_at=None,
        )
        execution_id = execution.id

    with database_empty.Session.begin() as session:
        count, rows = WorkflowsController.get_executions_paginated(
            session=session,
            page_number=0,
            page_size=10,
            search_term="controller_test_wf manual",
        )
        steps = WorkflowsController.get_steps(session=session, execution_id=execution_id)

        assert count == 1
        assert rows[0]["execution"].id == execution_id
        assert rows[0]["duration_s"] == 3
        assert [(s["step"].action, s["duration_s"]) for s in steps] == [
            ("refresh_bundle", 1),
            ("evaluate_policy", None),
        ]
