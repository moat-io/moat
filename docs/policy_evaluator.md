# Policy Evaluator

The policy evaluator materializes OPA's `FilterTables` decisions as a
queryable snapshot of which principals can access which tables. The results are
stored in the Moat PostgreSQL database in `policy_evaluator_results`; consumers
can query this table instead of requesting the current set of grants from OPA.
The snapshot is refreshed each time the evaluator runs.

## How it works

For the configured `policy_evaluator.platform`, the evaluator:

1. Loads the principals, data objects and rego files from the platform's
   current OPA bundle (the latest row in `opa_bundles`), so grouping uses
   exactly what OPA evaluates against. `None` principals are dropped and every
   principal must have a `groups` list. Principal `fq_name`s are looked up in the database by
   `user_name`; principals missing from the database are skipped. Table
   resources (`catalog.schema.table`) for the platform come from the database.
2. Collects every quoted string in the rego, lowercased, as the policy's
   literals.
3. Groups users and tables into profiles that OPA cannot tell apart:
   - user key: the user name if it is a literal or not lowercase, plus the
     whole principal with every list sorted;
   - table key: the table name if its full or short name is a literal or it is
     not lowercase, plus the catalog, the schema and the whole data object with
     every list sorted.

   The first member in sorted order represents its profile. Each profile with
   more than one member also contributes a sample, preferring a member whose
   lists are in a different order from the representative's. Users listed in
   `policy_evaluator.special_users` always get a profile of their own.
4. Starts a private OPA serving exactly the current bundle
   (`policy_evaluator.opa: private`, the default; `shared` uses `opa_client.*`
   instead) and sends every representative and sample user to it with every
   representative and sample table, in batches of `policy_evaluator.batch_size`
   (default `500`), with up to `policy_evaluator.max_workers` (default `4`)
   requests in flight. It evaluates the `FilterTables` operation at
   `policy_evaluator.opa_batch_path` (default `/v1/data/moat/trino/batch`) with
   strict builtin errors; a failed request or an undefined result fails the run.
   OPA returns the indices of allowed tables.
5. Self-checks the grouping: every sample must get exactly its
   representative's decisions. If not, the run fails before writing anything,
   listing up to 10 mismatches. The policy then depends on something grouping
   ignores (a name or list order); set `policy_evaluator.group_profiles: "false"`
   to evaluate every user against every table. The check samples one extra
   member per profile, so it is strong but not a full proof.
6. Copies each table profile's result to all of its tables, then each user
   profile's result to all of its users.
7. Stores the allowed principal/table pairs as a new snapshot (see
   [Snapshots and rollback](#snapshots-and-rollback)) and makes
   `policy_evaluator_results` hold exactly those grants for the configured
   platform and action:
   - new grants are inserted, recording the bundle's `e_tag` and `policy_hash`;
   - grants no longer allowed are deleted;
   - unchanged grants are not written.

`policy_evaluator_results` holds only current grants. A revoked grant is
deleted from it (with its role mapping) but stays in `policy_evaluator_grants`
for history. A grant that returns gets its original id back, and a new
`record_created_date`.

## Where results are written

Results are written to the `policy_evaluator_results` table in the configured
Moat database. Each row represents one current principal/resource grant:

| Column | Description |
|---|---|
| `principal_fq_name` | Fully qualified principal name. |
| `resource_fq_name` | Fully qualified table resource name. |
| `platform` | Platform evaluated, configured by `policy_evaluator.platform`. |
| `action` | OPA operation evaluated (`FilterTables`). |
| `id` | The grant's id in `policy_evaluator_grants`. |
| `bundle_e_tag` | ETag of the bundle that granted it. |
| `bundle_policy_hash` | Policy hash of that bundle. |
| `record_created_date` | When the grant became current. |
| `record_updated_date` | When the row was last changed. |

Indexes back the ACL API's queries: `(record_created_date, id)` for the default
sort and `newer_than`, `resource_fq_name` for the resource prefix filter, and on
PostgreSQL trigram (`pg_trgm`) indexes on `principal_fq_name` and
`resource_fq_name` for search. Search is unindexed on MySQL.

For example, query current grants with:

```sql
SELECT principal_fq_name, resource_fq_name
FROM policy_evaluator_results
WHERE platform = 'trino'
  AND action = 'FilterTables';
```

## Snapshots and rollback

Every evaluation stores the ids of the grants it allowed as a compressed
Roaring bitmap in `policy_evaluator_snapshots`, in the same transaction as the
results, so a failed run leaves no trace. `policy_evaluator_grants` keeps every
grant a retained snapshot references, revoked ones included, so any retained
snapshot can be read back in full and compared with any other.
`policy_evaluator_state` records, per platform and action, the active and the
latest snapshot. Its row is locked by evaluations, rollbacks and garbage
collection, so they never run at the same time for one platform.

```bash
python -m cli.src.cli policy-snapshots list              # id, status, size, bundle, flags
python -m cli.src.cli policy-snapshots diff 3 7          # added/removed/unchanged counts
python -m cli.src.cli policy-snapshots diff 3 7 --details
python -m cli.src.cli policy-snapshots rollback 3
python -m cli.src.cli policy-snapshots promote
python -m cli.src.cli policy-snapshots gc
```

- `rollback` makes a retained snapshot the current grants, writing only the
  rows that differ, then remaps roles. It pins that snapshot: later evaluations
  are still stored (and become the latest) but are not applied.
- `promote` applies the latest snapshot and unpins.
- `gc` expires all but the latest `policy_evaluator.snapshot_retention`
  snapshots (never the active one), then deletes grants no retained snapshot
  references, in batches of 1,000. If an evaluation stores a snapshot while it
  runs, it stops; run it again.

In the UI, **Admin → ETag Comparison** compares any two retained snapshots: it
shows the added, removed and unchanged counts, and pages through the added or
removed grants.

The migration to this layout turns the current grants into each platform's
first snapshot. Revoked rows move to `policy_evaluator_grants`; earlier history
was never recorded and cannot be recovered.

## Performance

`moat/src/_scripts/benchmark_policy_snapshots.py` merges synthetic evaluations
shaped like the performance dataset (12,245 tables per user) and times history,
diff, rollback, promote and gc:

```bash
CONFIG_FILE_PATH=<config> PYTHONPATH=moat/src \
  python moat/src/_scripts/benchmark_policy_snapshots.py --grants 8000000 --runs 2
```

`--trace` prints statements slower than a second, and `--pg-set NAME=VALUE`
applies a Postgres setting to every connection.

Measured with 8M grants per evaluation and 80% overlap between runs, on
Postgres 16.2 with default settings (128 MB shared buffers) in a 4-CPU, 4 GB VM:

| Operation | Time |
|---|---|
| First evaluation (8M new grants) | 4.2 min |
| Evaluation with 1.6M grants in and 1.6M out | 6.5-8 min |
| Unchanged evaluation | 4.3-6.8 min |
| Rollback / promote (1.6M grants each way) | 1.2-1.3 min |
| Diff counts, snapshot list, a page of a diff | under 0.1 s |
| gc of 1.6M unreferenced grants | 31 s |

A snapshot of 8M grants is 1.1-1.3 MB, and the Python process peaks at 3.3 GB.
Inserting result rows costs the most, as it maintains the ACL search's trigram
indexes. Doubling the grants from 4M to 8M makes an evaluation about 3.5 times
slower, because the tables outgrow the 128 MB buffer cache; more
`shared_buffers` and memory help most. Before this layout, the second 1M-grant
evaluation did not finish in 20 minutes.

Every slow statement already uses a hash or merge join, so
`enable_nestloop = off` does not speed evaluations up (one ran 15% slower), and
it makes gc take hours: each batch of 1,000 ids then scans all results instead
of looking them up. Leave it on unless an instance's planner picks nested loops
for the merge; `policy_evaluator.postgres_enable_nestloop: "false"` then turns
them off for the merge, rollback and promote transactions only, never for gc.

## Mapping ACLs to generic roles

`map-acl-roles` assigns each ACL row to a generic role and stores the
assignment in `roles`. The table has one row
per ACL entry: `policy_evaluator_result_id` references the ACL row's existing
primary key (`policy_evaluator_results.id`), and `role_id` identifies its
role. No role spans platform instances or actions.

Roles are formed by grouping each platform/action's sorted distinct principals
and resources into configured-size buckets. Every mapping in a bucket pair has
at most the configured number of distinct users and resources. Role IDs are
derived from the platform, action, and bucket positions; they are opaque and
may change when ACL changes shift bucket boundaries or when limits change.
Incomplete ACL rows are not assigned.

The mapper performs ranking, assignment, upsert, and cleanup in SQL; ACL rows
are not loaded into Python. Each run recalculates assignments from the ACLs
in the database, but only inserts, changes, or removes mapping rows whose
assignments differ. This favors correctness when grants are deactivated or
changed while keeping the large data operation inside PostgreSQL. It does not
connect to any of the platforms represented by the ACLs.

Run it after the database migration:

```bash
python -m cli.src.cli map-acl-roles
```

The default limits are 500 distinct users and 500 distinct resources per role.
Set `role_mapper.max_users_per_role` and
`role_mapper.max_resources_per_role` to positive integers to match a target
platform's limits. Roles are generic database records; platform-specific
adapters can read the ACL entries for each role and apply them to their target.

## Invoking from the CLI

The Click CLI command is `evaluate-policy`. Run it in an environment configured
to connect to both PostgreSQL and OPA. For the repository's Docker Compose
development environment, start PostgreSQL and OPA, then run:

```bash
podman-compose up -d postgres opa
./test.sh policy-evaluator
```

The helper runs `python -m cli.src.cli evaluate-policy` in a one-off Moat
container, with `CONFIG_FILE_PATH=config/config.docker.yaml`. It does not start
the services, migrate the database, or populate principals and resources.
Ensure the database is migrated and contains the relevant principals and
platform resources before invoking the command. In another configured
environment, invoke the CLI directly:

```bash
python -m cli.src.cli evaluate-policy
```

or in a container:
```bash
./entrypoint.sh policy-evaluator
```

The evaluator is suitable for scheduled execution, such as a Kubernetes
`CronJob`, to keep the stored snapshot current.

## Running on bundle change

Add `evaluate_policy` as a step after `refresh_bundle` with `when: bundle_change`
(see [Workflows](workflow.md)). The refresh fires `bundle_change` only when it
generated a new bundle, so the evaluation runs once per change; otherwise the step
and the run are recorded as skipped. Only one run of the workflow happens at a
time, and triggers that arrive during it are folded into a single queued run:

```yaml
workflow.workflows:
  refresh_bundle:
    trigger: {type: cron, cron: "* * * * *"}
    steps:
      - action: refresh_bundle
      - action: evaluate_policy
        when: bundle_change
```

## Checking grouping against a mock bundle

`moat/src/_scripts/gen_mock_bundle.py` writes a synthetic bundle (`.manifest`,
`policy.rego` in package `moat.trino`, `data.json`) whose policy depends on
user and table names, a catalog, a schema and a user's first Area. With
`--check` it starts a local `opa` on the bundle, runs the evaluator, compares 40
sampled users with an ungrouped OPA run, and confirms that a user with the same
Areas in reverse order makes the self-check fail:

```bash
PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.yaml \
  python moat/src/_scripts/gen_mock_bundle.py /tmp/mock_bundle --check
```

Expected log: `Grouped 1,244 users into 338 user profiles; 336,182 OPA checks
instead of 15,232,780`, which is (338 + 69) × (460 + 366) evaluated pairs.

## Configuration

See [Configuration Properties](config/properties.md) for
`policy_evaluator.batch_size`, `policy_evaluator.platform`,
`policy_evaluator.opa_batch_path`, `policy_evaluator.special_users`,
`policy_evaluator.group_profiles`, `policy_evaluator.opa`,
`policy_evaluator.max_workers`, `policy_evaluator.postgres_enable_nestloop`,
`policy_evaluator.snapshot_retention`,
`role_mapper.max_users_per_role` and
`role_mapper.max_resources_per_role`.
