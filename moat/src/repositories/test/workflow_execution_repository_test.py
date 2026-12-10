from datetime import datetime, timedelta, timezone

from database import Database
from repositories import WorkflowExecutionRepository
from repositories.src.workflow_execution_repository import _mysql_lock_key, _signed_int32


def test_execution_and_step_lifecycle(database_empty: Database) -> None:
    now = datetime.now(timezone.utc)
    with database_empty.Session.begin() as session:
        queued = WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="repo_test_wf",
            trigger_type="cron",
            status="queued",
            created_at=now,
        )
        queued_id = queued.id
        assert (
            WorkflowExecutionRepository.get_active_queued_execution_id(
                session=session,
                workflow_name="repo_test_wf",
                created_after=now - timedelta(minutes=5),
            )
            == queued_id
        )
        assert (
            WorkflowExecutionRepository.get_active_queued_execution_id(
                session=session,
                workflow_name="repo_test_wf",
                created_after=now + timedelta(minutes=1),
            )
            is None
        )

        step = WorkflowExecutionRepository.create_step_execution(
            session=session,
            workflow_execution_id=queued_id,
            step_index=0,
            action="refresh_bundle",
            status="running",
            started_at=now,
        )
        WorkflowExecutionRepository.update_step_execution(
            session=session,
            step_id=step.id,
            status="success",
            result="new bundle e1 (trino)",
            completed_at=now + timedelta(seconds=1),
        )
        WorkflowExecutionRepository.update_execution(
            session=session,
            execution_id=queued_id,
            status="success",
            started_at=now,
            completed_at=now + timedelta(seconds=1),
        )

    with database_empty.Session.begin() as session:
        loaded = WorkflowExecutionRepository.get_execution_by_id(
            session=session, execution_id=queued_id
        )
        assert loaded is not None
        assert loaded.status == "success"
        steps = WorkflowExecutionRepository.get_steps_for_execution(
            session=session, execution_id=queued_id
        )
        assert len(steps) == 1
        assert steps[0].result == "new bundle e1 (trino)"

        deleted_steps = WorkflowExecutionRepository.delete_steps_for_execution(
            session=session, execution_id=queued_id
        )
        assert deleted_steps == 1
        assert (
            WorkflowExecutionRepository.get_steps_for_execution(
                session=session, execution_id=queued_id
            )
            == []
        )


def test_latest_by_names_pagination_and_pruning(database_empty: Database) -> None:
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=10)
    with database_empty.Session.begin() as session:
        old_exec = WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="wf_alpha",
            trigger_type="cron",
            status="success",
            created_at=old,
        )
        WorkflowExecutionRepository.update_execution(
            session=session, execution_id=old_exec.id, completed_at=old
        )
        WorkflowExecutionRepository.create_step_execution(
            session=session,
            workflow_execution_id=old_exec.id,
            step_index=0,
            action="refresh_bundle",
            status="success",
        )

        recent_exec = WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="wf_alpha",
            trigger_type="workflow_success",
            status="failure",
            triggered_by_execution_id=old_exec.id,
            created_at=now,
        )
        WorkflowExecutionRepository.update_execution(
            session=session, execution_id=recent_exec.id, completed_at=now
        )
        old_id, recent_id = old_exec.id, recent_exec.id

    with database_empty.Session.begin() as session:
        latest = WorkflowExecutionRepository.get_latest_by_workflow_names(
            session=session, workflow_names=["wf_alpha", "wf_missing"]
        )
        assert set(latest) == {"wf_alpha"}
        assert latest["wf_alpha"].id == recent_id

        count, rows = WorkflowExecutionRepository.get_executions_paginated(
            session=session,
            page_number=0,
            page_size=10,
            search_term="wf_alpha, failure",
        )
        assert count == 1
        assert rows[0].id == recent_id

        # '_' and '%' are escaped rather than acting as wildcards
        WorkflowExecutionRepository.create_execution(
            session=session,
            workflow_name="wfXalpha",
            trigger_type="manual",
            status="failure",
            created_at=now,
        )
        escaped_count, escaped_rows = WorkflowExecutionRepository.get_executions_paginated(
            session=session,
            page_number=0,
            page_size=10,
            search_term="wf_alpha",
        )
        assert escaped_count == 2
        assert {r.workflow_name for r in escaped_rows} == {"wf_alpha"}
        pct_count, _ = WorkflowExecutionRepository.get_executions_paginated(
            session=session,
            page_number=0,
            page_size=10,
            search_term="%",
        )
        assert pct_count == 0

        deleted = WorkflowExecutionRepository.delete_finished_before(
            session=session, cutoff=now - timedelta(days=1), batch_size=1
        )
        assert deleted == 1
        assert (
            WorkflowExecutionRepository.get_execution_by_id(
                session=session, execution_id=old_id
            )
            is None
        )
        surviving = WorkflowExecutionRepository.get_execution_by_id(
            session=session, execution_id=recent_id
        )
        assert surviving is not None
        assert surviving.triggered_by_execution_id is None


def test_workflow_lock_and_lock_key_helpers(database_empty: Database) -> None:
    with WorkflowExecutionRepository.workflow_lock(database_empty, "lock_test_wf"):
        pass

    short_key = _mysql_lock_key("nightly")
    assert short_key == "moat_workflow:nightly"
    assert len(short_key) <= 64

    long_a = "workflow_" + ("a" * 80) + "_one"
    long_b = "workflow_" + ("a" * 80) + "_two"
    key_a = _mysql_lock_key(long_a)
    key_b = _mysql_lock_key(long_b)
    assert len(key_a) <= 64 and len(key_b) <= 64
    assert key_a != key_b

    assert _signed_int32(0x7FFFFFFF) == 0x7FFFFFFF
    assert _signed_int32(0x80000000) == -2147483648
