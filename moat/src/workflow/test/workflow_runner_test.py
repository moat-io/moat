import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Generator
from unittest import mock

import pytest
import yaml
from database import Database
from models import OpaBundleDbo, WorkflowExecutionDbo, WorkflowStepExecutionDbo
from sqlalchemy import select

from ..src import workflow_runner as workflow_runner_module
from ..src.celery_app import build_beat_schedule
from ..src.kubernetes_cronjobs import render_cronjobs
from ..src.workflow_config import WorkflowConfig
from ..src.workflow_runner import SkipWorkflow, StepResult, WorkflowRunner

WORKFLOWS: dict = {
    "nightly": {
        "trigger": {"type": "cron", "cron": "0 2 * * 1"},
        "steps": [{"action": "a", "args": {"x": 1}}, {"action": "b"}],
    },
    "timed": {"trigger": {"type": "interval", "interval_s": 60}, "steps": [{"action": "b"}]},
    "on_bundle": {"trigger": {"type": "bundle_change"}, "steps": [{"action": "b"}]},
    "by_hand": {"trigger": {"type": "manual"}, "steps": [{"action": "a"}]},
    "after_nightly": {"trigger": {"type": "workflow_success", "workflow": "nightly"}, "steps": [{"action": "b"}]},
}


@pytest.fixture
def runner(database_empty: Database) -> Generator[WorkflowRunner, Any, None]:
    runner = WorkflowRunner(database=database_empty, event_logger=mock.Mock())
    runner.actions = {"a": mock.Mock(), "b": mock.Mock()}
    runner.workflows = WORKFLOWS
    runner.validate()
    # never reach a real broker from tests
    with mock.patch.object(workflow_runner_module, "celery_app"):
        yield runner


def _add_dbo(runner: WorkflowRunner, row) -> int:
    with runner.database.Session.begin() as session:
        session.add(row)
        session.flush()
        return row.id


def _execution(runner: WorkflowRunner, execution_id: int) -> tuple:
    with runner.database.Session() as session:
        execution = session.get(WorkflowExecutionDbo, execution_id)
        steps = session.scalars(
            select(WorkflowStepExecutionDbo)
            .where(WorkflowStepExecutionDbo.workflow_execution_id == execution_id)
            .order_by(WorkflowStepExecutionDbo.step_index)
        ).all()
        return execution, [(s.action, s.status) for s in steps]


def _latest_execution_id(runner: WorkflowRunner, name: str | None = None) -> int:
    query = select(WorkflowExecutionDbo.id).order_by(WorkflowExecutionDbo.id.desc())
    if name:
        query = query.where(WorkflowExecutionDbo.workflow_name == name)
    with runner.database.Session() as session:
        return session.scalar(query)


def test_run_records_steps_in_order(runner: WorkflowRunner) -> None:
    assert runner.run("nightly", trigger_type="cron") is True
    runner.actions["a"].assert_called_once_with(x=1)
    runner.actions["b"].assert_called_once_with()

    execution, steps = _execution(runner, _latest_execution_id(runner, "nightly"))
    assert (execution.workflow_name, execution.trigger_type, execution.status) == ("nightly", "cron", "success")
    assert execution.started_at and execution.completed_at
    assert steps == [("a", "success"), ("b", "success")]


def test_run_stops_at_failing_step(runner: WorkflowRunner) -> None:
    runner.actions["a"].side_effect = RuntimeError("boom")
    assert runner.run("nightly") is False
    runner.actions["b"].assert_not_called()

    execution, steps = _execution(runner, _latest_execution_id(runner))
    assert execution.status == "failure"
    assert "boom" in execution.error
    assert steps == [("a", "failure")]


def test_enqueue_records_queued_execution_and_runs_it(runner: WorkflowRunner) -> None:
    with mock.patch.object(workflow_runner_module, "celery_app") as celery_app:
        execution_id = runner.enqueue("by_hand", trigger_type="manual")
    celery_app.send_task.assert_called_once_with("workflow.run", args=("by_hand", "manual", execution_id))
    assert _execution(runner, execution_id)[0].status == "queued"

    # what the celery task does with the queued row
    runner.run("by_hand", trigger_type="manual", execution_id=execution_id)
    assert _execution(runner, execution_id)[0].status == "success"


def test_enqueue_records_the_triggering_run(runner: WorkflowRunner) -> None:
    upstream_id = _add_dbo(
        runner,
        WorkflowExecutionDbo(workflow_name="nightly", trigger_type="cron", status="success"),
    )
    with mock.patch.object(workflow_runner_module, "celery_app"):
        execution_id = runner.enqueue("on_bundle", trigger_type="bundle_change", triggered_by=upstream_id)
    assert _execution(runner, execution_id)[0].triggered_by_execution_id == upstream_id


def test_enqueue_marks_failure_when_broker_is_down(runner: WorkflowRunner) -> None:
    with mock.patch.object(workflow_runner_module, "celery_app") as celery_app:
        celery_app.send_task.side_effect = ConnectionError("no broker")
        with pytest.raises(ConnectionError):
            runner.enqueue("by_hand", trigger_type="manual")
    assert _execution(runner, _latest_execution_id(runner))[0].status == "failure"


def test_enqueue_triggered_only_matching_workflows(runner: WorkflowRunner) -> None:
    with mock.patch.object(runner, "enqueue") as enqueue:
        runner.enqueue_triggered("bundle_change")
    enqueue.assert_called_once_with(name="on_bundle", trigger_type="bundle_change", triggered_by=None)


@pytest.mark.parametrize("fails, expected_enqueues", [(False, 1), (True, 0)])
def test_success_enqueues_downstream(runner: WorkflowRunner, fails: bool, expected_enqueues: int) -> None:
    runner.actions["b"].side_effect = RuntimeError("boom") if fails else None
    with mock.patch.object(runner, "enqueue") as enqueue:
        runner.run("nightly")
    assert enqueue.call_count == expected_enqueues
    if expected_enqueues:
        enqueue.assert_called_once_with(
            name="after_nightly", trigger_type="workflow_success", triggered_by=_latest_execution_id(runner, "nightly")
        )


def test_downstream_enqueue_failure_keeps_upstream_success(runner: WorkflowRunner) -> None:
    with mock.patch.object(runner, "enqueue", side_effect=ConnectionError("no broker")):
        assert runner.run("nightly") is True
    assert _execution(runner, _latest_execution_id(runner, "nightly"))[0].status == "success"


def test_skip_stops_the_run_without_downstream(runner: WorkflowRunner) -> None:
    runner.actions["a"].side_effect = SkipWorkflow("nothing to do")
    with mock.patch.object(runner, "enqueue") as enqueue:
        assert runner.run("nightly") is True
    runner.actions["b"].assert_not_called()
    enqueue.assert_not_called()

    execution, steps = _execution(runner, _latest_execution_id(runner, "nightly"))
    assert execution.status == "skipped"
    assert "nothing to do" in execution.error
    assert steps == [("a", "skipped")]


@pytest.mark.parametrize("fails", [False, True])
def test_step_events_trigger_workflows_even_if_a_later_step_fails(runner: WorkflowRunner, fails: bool) -> None:
    runner.actions["a"].return_value = StepResult(result="new bundle abc (trino)", event="bundle_change")
    runner.actions["b"].side_effect = RuntimeError("boom") if fails else None
    with mock.patch.object(runner, "enqueue") as enqueue:
        runner.run("nightly")
    upstream_id = _latest_execution_id(runner, "nightly")
    assert mock.call(name="on_bundle", trigger_type="bundle_change", triggered_by=upstream_id) in enqueue.call_args_list
    with runner.database.Session() as session:
        step = session.scalars(
            select(WorkflowStepExecutionDbo).where(WorkflowStepExecutionDbo.workflow_execution_id == upstream_id)
        ).first()
        assert step.result == "new bundle abc (trino)"


@pytest.mark.parametrize("new_bundle", [True, False])
def test_refresh_bundle_fires_bundle_change_only_for_a_new_bundle(runner: WorkflowRunner, new_bundle: bool) -> None:
    def refresh_bundle(**_):
        with runner.database.Session.begin() as session:
            # an unrelated platform bundle should not falsely fire bundle_change for trino
            session.add(OpaBundleDbo(platform="spark", e_tag="etag-spark"))
            if new_bundle:
                session.add(OpaBundleDbo(platform="trino", e_tag="etag-new"))

    with mock.patch.object(workflow_runner_module.BundleService, "refresh_bundle", side_effect=refresh_bundle):
        if new_bundle:
            outcome = runner._refresh_bundle(platform="trino")
            assert outcome.event == "bundle_change"
            assert outcome.result == "new bundle etag-new (trino)"
        else:
            assert runner._refresh_bundle(platform="trino") == StepResult(result="bundle unchanged")


@pytest.mark.parametrize("changed", [True, False])
def test_when_step_runs_only_after_its_event(runner: WorkflowRunner, changed: bool) -> None:
    refresh = mock.Mock(return_value=StepResult(result="x", event="bundle_change" if changed else None))
    evaluate = mock.Mock(return_value=StepResult(result="evaluated"))
    runner.actions.update({"refresh_bundle": refresh, "evaluate_policy": evaluate})
    runner.workflows = {
        "refresh": {
            "trigger": {"type": "manual"},
            "steps": [{"action": "refresh_bundle"}, {"action": "evaluate_policy", "when": "bundle_change"}],
        }
    }
    runner.validate()
    with mock.patch.object(runner, "enqueue"):
        assert runner.run("refresh") is True

    assert evaluate.called is changed
    execution, steps = _execution(runner, _latest_execution_id(runner, "refresh"))
    if changed:
        assert (execution.status, steps) == ("success", [("refresh_bundle", "success"), ("evaluate_policy", "success")])
    else:
        assert (execution.status, steps) == ("skipped", [("refresh_bundle", "success"), ("evaluate_policy", "skipped")])
        assert "no bundle_change" in execution.error


def test_validate_rejects_when_no_earlier_step_fires_the_event(runner: WorkflowRunner) -> None:
    runner.actions.update({"refresh_bundle": mock.Mock(), "evaluate_policy": mock.Mock()})
    runner.workflows = {
        "bad": {
            "trigger": {"type": "manual"},
            "steps": [{"action": "evaluate_policy", "when": "bundle_change"}, {"action": "refresh_bundle"}],
        }
    }
    with pytest.raises(ValueError, match="no earlier step fires"):
        runner.validate()


def test_clean_up_workflow_history_keeps_recent_and_unfinished_runs(runner: WorkflowRunner) -> None:
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=31)
    dbo = WorkflowExecutionDbo

    def add(status: str, when: datetime, triggered_by: int | None = None) -> int:
        execution_id = _add_dbo(
            runner,
            dbo(
                workflow_name="nightly",
                trigger_type="cron",
                status=status,
                created_at=when,
                completed_at=when if status not in ("queued", "running") else None,
                triggered_by_execution_id=triggered_by,
            ),
        )
        _add_dbo(
            runner,
            WorkflowStepExecutionDbo(
                workflow_execution_id=execution_id, step_index=0, action="a", status=status
            ),
        )
        return execution_id

    old_done = add("success", old)
    old_running = add("running", old)
    recent = add("success", now, triggered_by=old_done)
    runner.config.history_retention_hours = 720

    outcome = runner._clean_up_workflow_history()

    with runner.database.Session() as session:
        remaining = set(session.scalars(select(dbo.id).where(dbo.id.in_([old_done, old_running, recent]))))
        old_steps = session.scalars(
            select(WorkflowStepExecutionDbo).where(WorkflowStepExecutionDbo.workflow_execution_id == old_done)
        ).all()
        recent_trigger = session.get(dbo, recent).triggered_by_execution_id
    assert remaining == {old_running, recent}
    assert old_steps == []
    assert recent_trigger is None
    assert outcome.result.endswith("runs older than 720 hours")


def test_enqueue_folds_into_an_already_queued_run(runner: WorkflowRunner) -> None:
    with mock.patch.object(workflow_runner_module, "celery_app") as celery_app:
        first = runner.enqueue("by_hand", trigger_type="manual")
        second = runner.enqueue("by_hand", trigger_type="manual")
        # a direct start (beat, cli) folds in too
        assert runner.run("by_hand", trigger_type="cron") is True
    assert first == second
    celery_app.send_task.assert_called_once()
    runner.actions["a"].assert_not_called()

    # once it runs, the next trigger queues a new run
    runner.run("by_hand", execution_id=first)
    with mock.patch.object(workflow_runner_module, "celery_app"):
        assert runner.enqueue("by_hand", trigger_type="manual") != first


def test_redelivered_execution_skips_completed_and_cleans_crashed_running_steps(
    runner: WorkflowRunner,
) -> None:
    # 1. Redelivery of an already-succeeded execution does not re-run actions or re-enqueue downstream
    done_id = _add_dbo(
        runner,
        WorkflowExecutionDbo(workflow_name="nightly", trigger_type="cron", status="success"),
    )
    with mock.patch.object(runner, "enqueue") as enqueue:
        assert runner.run("nightly", trigger_type="cron", execution_id=done_id) is True
    runner.actions["a"].assert_not_called()
    enqueue.assert_not_called()

    # 2. Redelivery of a crashed mid-run execution purges orphaned step rows before re-running
    crashed_id = _add_dbo(
        runner,
        WorkflowExecutionDbo(workflow_name="nightly", trigger_type="cron", status="running"),
    )
    _add_dbo(
        runner,
        WorkflowStepExecutionDbo(
            workflow_execution_id=crashed_id, step_index=0, action="a", status="running"
        ),
    )
    with mock.patch.object(runner, "enqueue"):
        assert runner.run("nightly", trigger_type="cron", execution_id=crashed_id) is True
    execution, steps = _execution(runner, crashed_id)
    assert execution.status == "success"
    assert steps == [("a", "success"), ("b", "success")]


def test_runs_of_the_same_workflow_wait_for_each_other(runner: WorkflowRunner) -> None:
    started, release = threading.Event(), threading.Event()
    runner.actions["a"].side_effect = lambda **_: (started.set(), release.wait(10))
    first_id, second_id = (
        _add_dbo(
            runner,
            WorkflowExecutionDbo(workflow_name="by_hand", trigger_type="manual", status="queued"),
        )
        for _ in range(2)
    )
    first = threading.Thread(target=runner.run, args=("by_hand",), kwargs={"execution_id": first_id})
    first.start()
    assert started.wait(10)

    second = threading.Thread(target=runner.run, args=("by_hand",), kwargs={"execution_id": second_id})
    second.start()
    second.join(1)
    # still waiting for the lock, so not started
    assert second.is_alive()
    assert _execution(runner, second_id)[0].status == "queued"

    release.set()
    first.join(10)
    second.join(10)
    assert _execution(runner, second_id)[0].status == "success"


def test_run_unknown_workflow_raises(runner: WorkflowRunner) -> None:
    with pytest.raises(ValueError):
        runner.run("missing")


@pytest.mark.parametrize(
    "scheduler, workflow",
    [
        ("native", {"trigger": {"type": "hourly"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "cron", "cron": "0 2 * *"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "cron", "cron": "99 2 * * *"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "cron", "cron": "foo * * * *"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "interval"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "interval", "interval_s": None}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "interval", "interval_s": "abc"}, "steps": [{"action": "a"}]}),
        ("kubernetes", {"trigger": {"type": "interval", "interval_s": 5}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "manual"}, "steps": []}),
        ("native", {"trigger": {"type": "manual"}, "steps": [{"action": "nope"}]}),
        ("native", {"trigger": {"type": "manual"}, "steps": [{"action": "a", "args": ["not-a-dict"]}]}),
        ("native", {"trigger": {"type": "workflow_success", "workflow": "missing"}, "steps": [{"action": "a"}]}),
        ("native", {"trigger": {"type": "workflow_success", "workflow": "bad"}, "steps": [{"action": "a"}]}),
    ],
)
def test_validate_rejects_bad_config(runner: WorkflowRunner, scheduler: str, workflow: dict) -> None:
    runner.config.scheduler = scheduler
    runner.workflows = {"bad": workflow}
    with pytest.raises(ValueError):
        runner.validate()


def test_validate_rejects_negative_history_retention_hours(runner: WorkflowRunner) -> None:
    runner.config.history_retention_hours = -1
    with pytest.raises(ValueError, match="history_retention_hours"):
        runner.validate()


def test_workflow_config_instances_do_not_share_mutable_defaults() -> None:
    first = WorkflowConfig()
    second = WorkflowConfig()
    first.workflows["refresh_bundle"]["steps"].append({"action": "evaluate_policy"})
    assert len(second.workflows["refresh_bundle"]["steps"]) == 1


def test_validate_rejects_workflow_success_cycle(runner: WorkflowRunner) -> None:
    runner.workflows = {
        "x": {"trigger": {"type": "workflow_success", "workflow": "y"}, "steps": [{"action": "a"}]},
        "y": {"trigger": {"type": "workflow_success", "workflow": "x"}, "steps": [{"action": "a"}]},
    }
    with pytest.raises(ValueError, match="cycle"):
        runner.validate()


def test_beat_schedule_native_only() -> None:
    config = WorkflowConfig()
    config.workflows = WORKFLOWS
    schedule = build_beat_schedule(config)
    assert set(schedule) == {"workflow:nightly", "workflow:timed"}
    assert schedule["workflow:nightly"]["args"] == ("nightly", "cron")
    assert schedule["workflow:nightly"]["schedule"].hour == {2}
    assert schedule["workflow:nightly"]["schedule"].day_of_week == {1}
    assert schedule["workflow:timed"]["schedule"] == 60.0

    config.scheduler = "kubernetes"
    assert build_beat_schedule(config) == {}


def test_render_cronjobs_sanitizes_names_uses_subpath_and_supports_enqueue() -> None:
    workflows = dict(WORKFLOWS)
    long_name = "Nightly__Sync__" + ("very_long_segment_" * 4)
    workflows[long_name] = {
        "trigger": {"type": "cron", "cron": "15 3 * * *"},
        "steps": [{"action": "a"}],
    }
    manifests = list(
        yaml.safe_load_all(
            render_cronjobs(
                workflows,
                image="moat:1",
                namespace="moat",
                config_map="cm",
                secret="sec",
                enqueue=True,
            )
        )
    )
    assert len(manifests) == 2
    nightly = manifests[0]
    assert nightly["metadata"]["name"] == "moat-workflow-nightly"
    assert nightly["spec"]["schedule"] == "0 2 * * 1"
    container = nightly["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]
    assert container["args"] == [
        "run-workflow",
        "--name",
        "nightly",
        "--trigger-type",
        "cron",
        "--enqueue",
    ]
    assert container["volumeMounts"] == [
        {
            "name": "cm",
            "mountPath": "/opt/moat/config.yaml",
            "subPath": "config.yaml",
            "readOnly": True,
        }
    ]

    long_cj_name = manifests[1]["metadata"]["name"]
    assert len(long_cj_name) <= 52
    assert long_cj_name == long_cj_name.lower()
    assert "_" not in long_cj_name


def test_render_cronjobs_disambiguates_colliding_slugs_sanitizes_volume_and_validates_cron() -> None:
    workflows = {
        "nightly_sync": {"trigger": {"type": "cron", "cron": "0 1 * * *"}, "steps": [{"action": "a"}]},
        "nightly-sync": {"trigger": {"type": "cron", "cron": "0 2 * * *"}, "steps": [{"action": "a"}]},
    }
    manifests = list(
        yaml.safe_load_all(
            render_cronjobs(
                workflows,
                image="moat:1",
                namespace="moat",
                config_map="moat.api.config",
                secret="sec",
            )
        )
    )
    assert len(manifests) == 2
    assert manifests[0]["metadata"]["name"] != manifests[1]["metadata"]["name"]
    pod_spec = manifests[0]["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    vol_name = pod_spec["volumes"][0]["name"]
    assert "." not in vol_name and len(vol_name) <= 63
    assert pod_spec["volumes"][0]["configMap"]["name"] == "moat.api.config"
    assert pod_spec["containers"][0]["volumeMounts"][0]["name"] == vol_name

    with pytest.raises(ValueError, match="invalid cron"):
        render_cronjobs(
            {"bad": {"trigger": {"type": "cron", "cron": "99 2 * * *"}, "steps": [{"action": "a"}]}},
            image="moat:1",
            namespace="moat",
            config_map="cm",
            secret="sec",
        )


def test_inline_run_cleans_up_queued_row_on_lock_error_and_interrupt(
    runner: WorkflowRunner,
) -> None:
    runner.workflows = {
        **runner.workflows,
        "inline_only": {"trigger": {"type": "manual"}, "steps": [{"action": "a"}]},
    }
    with mock.patch.object(
        workflow_runner_module.WorkflowExecutionRepository,
        "workflow_lock",
        side_effect=RuntimeError("lock failed"),
    ):
        with pytest.raises(RuntimeError, match="lock failed"):
            runner.run("inline_only", trigger_type="manual")

    failed_lock_id = _latest_execution_id(runner, "inline_only")
    assert _execution(runner, failed_lock_id)[0].status == "failure"

    # A subsequent inline run must NOT fold into the failed row as if it were still queued
    assert runner.run("inline_only", trigger_type="manual") is True
    runner.actions["a"].assert_called_once()

    # An interrupt mid-step marks both the step and the execution as failure
    runner.actions["a"].side_effect = KeyboardInterrupt("worker stopping")
    with pytest.raises(KeyboardInterrupt):
        runner.run("inline_only", trigger_type="manual")
    interrupted_id = _latest_execution_id(runner, "inline_only")
    execution, steps = _execution(runner, interrupted_id)
    assert execution.status == "failure"
    assert "interrupted" in execution.error
    assert steps == [("a", "failure")]


def test_runner_shares_database_with_ingestor_and_policy_evaluator(
    database_empty: Database,
) -> None:
    default_runner = WorkflowRunner(database=database_empty, event_logger=mock.Mock())
    with mock.patch.object(workflow_runner_module, "IngestionController") as ingestor_cls:
        default_runner.actions["ingest"](
            connector_name="ldap",
            platform="ldap",
            object_type="principal",
            deactivate_omitted=True,
        )
    ingestor_cls.assert_called_once_with(database=database_empty)

    with mock.patch.object(workflow_runner_module, "PolicyEvaluator") as evaluator_cls:
        evaluator_cls.return_value.evaluate.return_value = "ok"
        assert default_runner.actions["evaluate_policy"]() == StepResult(result="ok")
    evaluator_cls.assert_called_once_with(database=database_empty)


def test_cli_run_workflow_passes_trigger_type_and_disconnects() -> None:
    from click.testing import CliRunner
    from cli.src import cli as cli_module

    with (
        mock.patch.object(cli_module, "Database") as db_cls,
        mock.patch.object(cli_module, "EventLogger"),
        mock.patch.object(cli_module, "WorkflowRunner") as runner_cls,
    ):
        runner_cls.return_value.run.return_value = True
        res = CliRunner().invoke(
            cli_module.cli,
            ["run-workflow", "--name", "nightly", "--trigger-type", "cron"],
        )
        assert res.exit_code == 0
        runner_cls.return_value.run.assert_called_once_with(
            name="nightly", trigger_type="cron"
        )
        db_cls.return_value.disconnect.assert_called_once()
