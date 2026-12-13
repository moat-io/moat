# Workflows: config-driven, trigger-started jobs

A workflow is defined in config. A trigger starts it, its steps run in order on a Celery worker,
and every execution and step is recorded in the database.

Workflows replace moat's old worker loop. Without `workflow.workflows` in config, moat runs
`refresh_bundle` every minute, `clean_up_bundles` hourly and `clean_up_workflow_history` daily.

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

Setting `workflow.workflows` replaces the defaults, so keep a `refresh_bundle` workflow.

### Triggers

| Type | Fields | Who starts it |
|---|---|---|
| `cron` | `cron` (5 fields) | Celery beat (native) or a Kubernetes CronJob (kubernetes) |
| `interval` | `interval_s` | Celery beat; native scheduler only |
| `bundle_change` | none | queued when a `refresh_bundle` step, in any workflow, generated a new bundle |
| `manual` | none | `cli run-workflow --name <name> [--enqueue]` |
| `workflow_success` | `workflow` | queued on Celery when the named workflow succeeds, wherever that run happened |

### Actions

| Action | Does |
|---|---|
| `ingest` | runs an ingestion (`args`: `connector_name`, `object_type`, `platform`, `deactivate_omitted`) |
| `refresh_bundle` | builds a new bundle if data or policy changed (`args`: optional `platform`). A new bundle fires `bundle_change`; no change records "bundle unchanged" |
| `clean_up_bundles` | deletes bundles past retention |
| `clean_up_workflow_history` | deletes finished runs and their steps older than `workflow.history_retention_hours` (default 720, 30 days); queued and running runs are kept |
| `evaluate_policy` | runs the policy evaluator on a private OPA serving the current bundle |
| `sync_access` | reconciles the evaluated ACLs for a platform with its configured RBAC adapter (`args`: `platform`, optional `dry_run`) |

`args` are passed as keyword arguments. To add a new action, add one entry to `WorkflowRunner.actions`.
An action can raise `SkipWorkflow` to end the run as `skipped`, or return a `StepResult` with a
`result` line for the run history and an optional `event` that later steps can wait for and that
queues the workflows triggered by it.

### Conditional steps (`when`)

A step with `when: <event>` runs only if an earlier step of the same run fired that event.
Otherwise the step is recorded as `skipped` with the reason, the remaining steps don't run, and
the run is `skipped`. Validation rejects a `when` that no earlier step can fire. Today the only
event is `bundle_change`, fired by `refresh_bundle` when it built a new bundle:

```yaml
refresh_bundle:
  trigger: {type: interval, interval_s: 30}
  steps:
    - action: refresh_bundle
    - action: evaluate_policy
      when: bundle_change
```

### Behaviour

- Steps run in order. The first failing or skipping step stops the run, and later steps don't run.
- A `skipped` run (nothing to do) triggers no `workflow_success` workflows. Events a step fired
  (`bundle_change`) are queued even if a later step fails, since the bundle did change.
- **One run of a workflow at a time.** A run waits for a database lock named after its workflow
  (Postgres advisory lock, MySQL `GET_LOCK`). The lock belongs to the run's DB connection, so a
  crashed worker releases it.
- **Triggers are folded together.** While a run of a workflow is already `queued`, new triggers for
  it don't queue another one; at most one run is running and one is waiting. Each run reads the
  current state, so the waiting run covers every change before it.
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
- **kubernetes**: `cli render-workflow-cronjobs --image <img> [--namespace --config-map --secret --enqueue]`
  prints one CronJob per `cron` workflow. Each runs `run-workflow --name <name>` in-process by default
  (or passes `--enqueue` to dispatch onto Celery), with `concurrencyPolicy: Forbid`, and a failed run
  gives a non-zero exit code.

## Run history

Migration `2d8939312db0` adds:

- `workflow_executions`: `workflow_name`, `trigger_type`, `status` (queued, running, success, skipped, failure),
  `error`, `created_at`, `started_at`, `completed_at`
- `workflow_step_executions`: `workflow_execution_id`, `step_index`, `action`, `status`, `error`,
  `started_at`, `completed_at`

It also adds lineage:

- `workflow_executions.triggered_by_execution_id`: the run whose success or event queued this one
  (shown as `← #42` on the Workflows page). When triggers are folded together, the first one is kept.
- `workflow_step_executions.result`: what the step did. `refresh_bundle` records
  `new bundle <etag> (<platform>)` and `evaluate_policy` records `bundle <etag>: N grants (inserted, ...)`.
  The evaluation names the bundle it actually used, which matters when several changes were folded into one run.

If the broker is unreachable when a run is queued, the execution is marked `failure` rather than
staying `queued`.

```sql
select e.id, e.workflow_name, e.trigger_type, e.triggered_by_execution_id, e.status, e.started_at,
       s.step_index, s.action, s.status, s.result, s.error
from workflow_executions e left join workflow_step_executions s on s.workflow_execution_id = e.id
order by e.id desc, s.step_index;

-- which bundle change triggered which evaluation
select refresh.id as refresh_run, refresh.started_at as changed_at, refresh_step.result as built,
       evaluate.id as evaluate_run, evaluate.status, evaluate_step.result as evaluated
from workflow_executions evaluate
join workflow_step_executions evaluate_step on evaluate_step.workflow_execution_id = evaluate.id
join workflow_executions refresh on refresh.id = evaluate.triggered_by_execution_id
join workflow_step_executions refresh_step on refresh_step.workflow_execution_id = refresh.id
where evaluate_step.action = 'evaluate_policy' and refresh_step.action = 'refresh_bundle'
order by evaluate.id desc;
```

## What changed

| File | Change |
|---|---|
| `moat/src/workflow/` | new: config model, Celery app and beat schedule, runner, CronJob renderer, tests |
| `moat/src/models/src/dbos/workflow_execution_dbo.py` | new history tables |
| `moat/src/alembic/versions/2d8939312db0_policy_evaluator_bundle_and_workflows.py` | migration (evaluator bundle columns and indexes, workflow tables) |
| `moat/src/worker/` | removed; its jobs are the default `refresh_bundle` and `clean_up_bundles` workflows |
| `moat/src/policy_evaluator/` | `policy_evaluator.opa: private` (default) evaluates on a local OPA serving the evaluated bundle; `evaluate_on_bundle_change` removed |
| `moat/src/cli/src/cli.py` | `run-workflow`, `render-workflow-cronjobs`; `start-worker` removed |
| `entrypoint.sh` | `start-workflow-worker`, `start-workflow-scheduler` |
| `docker-compose.yaml` | `redis`, `moat_workflow_worker`, `moat_workflow_scheduler`; `moat_worker` removed |
| `kubernetes/` | worker container replaced by `workflow-worker` and `workflow-scheduler`; `redis.yaml` added |
| `scripts/start_workflows.sh` | runs Celery beat and a worker locally |
| `moat/config/*.yaml` | `workflow.*` keys and a commented example; `config.workflow_demo.yaml` demo |
| `requirements.in` / `requirements.txt` | `celery[redis]==5.5.3` (Linux-only `jeepney` and `secretstorage` pins kept by hand) |

## Running locally

The local setup uses the performance dataset by default: 1,244 users, 12,245 tables and its mock
policy, committed in `moat/seed_data/performance` (regenerate with
`python moat/src/_scripts/seed_db.py --generate-performance moat/seed_data/performance`). Add
`--small` to the scripts for the small `moat/seed_data` and the real policies in `opa/`.

**From the repo** (fast to iterate):
```bash
./scripts/start_local.sh          # fresh postgres (5433) and redis (6380)
./scripts/seed_and_view.sh        # migrate, seed, UI on :8000 (leave running)
./scripts/start_workflows.sh      # second terminal: celery beat + worker on config.local.yaml
```

**In containers, end to end:**
```bash
./scripts/start_docker.sh                  # docker-compose.yaml, small seed, UI on :8001
./scripts/start_docker.sh --performance    # docker-compose.performance.yaml, 1,244 users / 12,245 tables, UI on :8000
./scripts/start_docker.sh [--performance] logs   # follow the worker and scheduler
```
| | `docker-compose.yaml` (default) | `docker-compose.performance.yaml` |
|---|---|---|
| Data | `moat/seed_data`, policies in `opa/` | `moat/seed_data/performance` and its mock policy |
| Config | `config.docker.yaml` | `config.docker.performance.yaml` |
| Stack | the shared dev stack (OPA, Trino, Keycloak, ...); the script starts only moat, its worker, scheduler and their dependencies | postgres (5433), redis (6380), moat, worker, scheduler; torn down and fresh on every start |

In both, the `moat` container migrates, seeds and serves the UI; the worker refreshes the bundle
every 30s and evaluates policy in the same run when the bundle changed.

Other commands:

```bash
export PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.local.yaml
python -m cli.src.cli run-workflow --name refresh_bundle --enqueue   # via Celery
python -m cli.src.cli run-workflow --name refresh_bundle             # in-process
python -m cli.src.cli render-workflow-cronjobs --image ghcr.io/moat-io/moat:dev
```

### Verified containerised run (2026-12-10)

| # | Workflow | Steps | Result |
|---|---|---|---|
| 1 | `refresh_bundle` | refresh_bundle, evaluate_policy | success: new bundle, 8,020,411 grants inserted (OPA 65s, merge ~14 min on a 4 CPU / 4GB podman VM) |
| 2 | `refresh_bundle` | refresh_bundle, evaluate_policy | skipped: bundle unchanged, evaluate_policy skipped |
| 3 | `clean_up_workflow_history` | clean_up_workflow_history | success: deleted 0 runs older than 1 hours |

### Verified worker-less run (2026-12-08)

| # | Workflow | Started by | Result |
|---|---|---|---|
| 1 | `refresh_bundle` | interval | success: new bundle, fired `bundle_change` |
| 2 | `evaluate_policy` | `bundle_change` | success: private OPA on that bundle, 37 grants inserted |
| 3 | `refresh_bundle` | interval | skipped: "bundle unchanged", nothing downstream |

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

- `PYTHONPATH=moat/src ./venv/bin/pytest moat/src`: 250 passed on Postgres. Workflow tests mock the
  Celery app, so they never reach a real broker.
- Not verified on MySQL: the local MySQL accepted connections but never answered, so the test fixture hung.

## Not done / known risks

- Redis and Celery are now required for core moat: without them bundles are never refreshed.
- A queued run whose Celery message was lost (e.g. Redis restarted without persistence) blocks new
  runs of its workflow for up to 6 hours, until the row counts as expired.
- `evaluate-policy` from the CLI doesn't take the workflow lock, so it can run alongside a workflow
  evaluation and insert duplicate results.
- The 8M-grant performance merge has not been seen to finish in reasonable time.
- Admin → Workflows in the UI shows a graph of how workflows start each other (coloured by last run), the configured workflows and the run history; it cannot start runs.
- Only success chaining exists; nothing triggers on failure.
- Kubernetes Jobs that chain into Celery need network access to the broker (Redis).
- Run only one Celery beat instance, or scheduled runs fire twice.
- `task_acks_late` re-runs a task if its worker crashes mid-run. Redelivered runs skip executions that
  already reached a terminal status and purge partial step rows from crashed `running` attempts before re-executing.
- The bundle generator logs "Generated bundle with output: Error:" with nothing after it, but the
  bundle is still created. This comes from the existing bundle code and hasn't been investigated.
