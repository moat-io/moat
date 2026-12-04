# Workflows: config-driven, trigger-started jobs

Inspired by [riberry](https://github.com/srafehi/riberry) (Celery-driven workflow management).
A workflow is defined in config. A trigger starts it, its steps run in order on a Celery worker,
and every execution and step is recorded in the database.

| riberry | moat |
|---|---|
| Job (form + inputs) | `workflow.workflows.<name>` in config |
| JobSchedule (cron) | `trigger` (cron, interval, bundle_change, manual) |
| JobExecution | `workflow_executions` row |
| Step / stream | `workflow_step_executions` row |
| Celery app + poller | Celery worker + Celery beat |

## Defining a workflow

```yaml
workflow.scheduler: native            # native | kubernetes
workflow.broker_url: redis://localhost:6379/0
workflow.workflows:
  nightly_sync:
    trigger: {type: cron, cron: "0 2 * * *"}
    steps:
      - action: ingest
        args: {connector_name: ldap, object_type: principal, platform: ldap, deactivate_omitted: true}
      - action: refresh_bundle
        args: {platform: trino}
      - action: evaluate_policy
  after_sync:
    trigger: {type: workflow_success, workflow: nightly_sync}
    steps:
      - action: evaluate_policy
  reevaluate:
    trigger: {type: bundle_change}
    steps:
      - action: evaluate_policy
```

### Triggers

| Type | Fields | Who starts it |
|---|---|---|
| `cron` | `cron` (5 fields) | Celery beat (native) or a Kubernetes CronJob (kubernetes) |
| `interval` | `interval_s` | Celery beat; native scheduler only |
| `bundle_change` | none | the worker queues it whenever it generates a new bundle |
| `manual` | none | `cli run-workflow --name <name> [--enqueue]` |
| `workflow_success` | `workflow` | queued on Celery when the named workflow succeeds, wherever that run happened |

### Actions

`ingest`, `refresh_bundle` and `evaluate_policy` wrap existing moat operations. `args` are passed
as keyword arguments. To add a new action, add one entry to `WorkflowRunner.actions`.

### Behaviour

- Steps run in order. The first failing step stops the run, and later steps don't run.
- Config is validated at startup. An unknown trigger or action, an invalid cron, a missing
  `interval_s`, an empty `steps` list, or `interval` used with `scheduler: kubernetes` raises an error.
- Events (`start`, `success`, `failure`) still go to the event logger.

### Chaining workflows (`workflow_success`)

When a run succeeds, it queues every workflow whose trigger is `workflow_success` naming it. This works
from any process: a Celery worker, a Kubernetes Job, or `run-workflow` in a terminal. A step
can run as a Kubernetes Job and the follow-on workflows still run on Celery. The process
only needs to reach `workflow.broker_url`.

- A failed run triggers nothing downstream.
- If the downstream can't be queued (for example, the broker is down), the upstream run stays `success`,
  the downstream execution row is marked `failure`, and the error is logged.
- Validation rejects a trigger that names an unknown workflow, and any cycle (A → B → A).

### Scheduler modes

- **native**: Celery beat schedules `cron` and `interval` workflows using Celery's own crontab.
- **kubernetes**: `cli render-workflow-cronjobs --image <img> [--namespace --config-map --secret]`
  prints one CronJob per `cron` workflow. Each runs `run-workflow --name <name>` in-process,
  with `concurrencyPolicy: Forbid`, and a failed run gives a non-zero exit code.

## Run history

Migration `02e24949c606` adds:

- `workflow_executions`: `workflow_name`, `trigger_type`, `status` (queued, running, success, failure),
  `error`, `created_at`, `started_at`, `completed_at`
- `workflow_step_executions`: `workflow_execution_id`, `step_index`, `action`, `status`, `error`,
  `started_at`, `completed_at`

If the broker is unreachable when a run is queued, the execution is marked `failure` rather than
staying `queued`.

```sql
select e.id, e.workflow_name, e.trigger_type, e.status, s.step_index, s.action, s.status, s.error
from workflow_executions e left join workflow_step_executions s on s.workflow_execution_id = e.id
order by e.id desc, s.step_index;
```

## What changed

| File | Change |
|---|---|
| `moat/src/workflow/` | new: config model, Celery app and beat schedule, runner, CronJob renderer, tests |
| `moat/src/models/src/dbos/workflow_execution_dbo.py` | new history tables |
| `moat/src/alembic/versions/02e24949c606_workflow_executions.py` | migration |
| `moat/src/worker/src/worker.py` | queues `bundle_change` workflows when a new bundle is generated |
| `moat/src/cli/src/cli.py` | `run-workflow`, `render-workflow-cronjobs` |
| `entrypoint.sh` | `start-workflow-worker`, `start-workflow-scheduler` |
| `docker-compose.yaml` | `redis`, `moat_workflow_worker`, `moat_workflow_scheduler` |
| `moat/config/*.yaml` | `workflow.*` keys and a commented example; `config.workflow_demo.yaml` demo |
| `requirements.in` / `requirements.txt` | `celery[redis]==5.5.3` (Linux-only `jeepney` and `secretstorage` pins kept by hand) |

## Running locally

Run from the repo root, with the podman-compose stack up.

Once:
```bash
podman-compose up -d redis
export PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.workflow_demo.yaml
./venv/bin/alembic -c moat/alembic.ini upgrade head
```

Terminal 1, the Celery worker:
```bash
export PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.workflow_demo.yaml
./venv/bin/celery -A workflow.src.celery_app worker --loglevel=INFO --pool=solo   # solo avoids macOS fork crashes
```

Terminal 2, Celery beat:
```bash
export PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.workflow_demo.yaml
./venv/bin/celery -A workflow.src.celery_app beat --loglevel=INFO
```

Terminal 3:
```bash
export PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.workflow_demo.yaml
python -m cli.src.cli run-workflow --name by_hand_broken --enqueue   # via Celery
python -m cli.src.cli run-workflow --name every_minute               # in-process
python -m cli.src.cli render-workflow-cronjobs --image ghcr.io/moat-io/moat:dev
python -m cli.src.cli start-worker                                   # to see bundle_change triggers
```

### Verified demo run (2026-11-20)

| # | Workflow | Started by | Result |
|---|---|---|---|
| 1 | `by_hand_broken` | manual (`--enqueue`) | failure at step 0 `ingest` (unknown connector); `evaluate_policy` skipped |
| 2, 4 | `every_30s` | interval | `refresh_bundle` succeeded, about 30s apart |
| 3 | `every_minute` | cron `* * * * *` | `refresh_bundle` and `evaluate_policy` succeeded |

### Verified chaining run (2026-11-20)

With only the Celery worker running, `run-workflow --name every_minute` ran in-process, as a Kubernetes
Job would. It succeeded (execution 5, exit 0) and queued `after_every_minute`, which the Celery
worker then ran (execution 6, `workflow_success`, success).

## Tests

- `PYTHONPATH=moat/src ./venv/bin/pytest moat/src`: 234 passed on Postgres. Workflow tests mock the
  Celery app, so they never reach a real broker.
- Not verified on MySQL: the local MySQL accepted connections but never answered, so the test fixture hung.

## Not done / known risks

- `kubernetes/deployment.yaml` doesn't include a Celery worker or Redis yet. Kubernetes mode still
  needs them for `bundle_change` workflows and `--enqueue`.
- No API or UI for run history yet.
- A downstream execution doesn't record which upstream execution triggered it (no parent id column).
- Only success chaining exists; nothing triggers on failure.
- Kubernetes Jobs that chain into Celery need network access to the broker (Redis).
- Run only one Celery beat instance, or scheduled runs fire twice.
- `task_acks_late` re-runs a task if its worker crashes mid-run. The retry writes its steps into the
  same execution row, alongside the steps from the crashed attempt.
- `policy_evaluator.evaluate_on_bundle_change` still works. Using it together with a
  `bundle_change` workflow that runs `evaluate_policy` evaluates policy twice.
- The bundle generator logs "Generated bundle with output: Error:" with nothing after it, but the
  bundle is still created. This comes from the existing bundle code and hasn't been investigated.
