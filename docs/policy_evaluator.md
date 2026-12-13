# Policy Evaluator

The policy evaluator materializes OPA's `FilterTables` decisions as a
queryable snapshot of which principals can access which tables. The results are
stored in the Moat PostgreSQL database in `policy_evaluator_results`; consumers
can query this table instead of requesting the current set of grants from OPA.
The snapshot is refreshed each time the evaluator runs. The evaluator writes
table-level ACL rows only; it does not produce column-level ACL rows. A separate
source must populate column ACL rows if an access-control adapter needs them;
see [Access-control adapters](adapters.md).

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
7. Reconciles the allowed principal/table pairs with the database rows for the
   configured platform and action:
   - new grants are inserted;
   - grants that become allowed again are reactivated;
   - grants no longer allowed are soft-deleted by setting `active = false`.

   Inserted and changed rows record the bundle's `e_tag` and `policy_hash`.

Rows are not physically deleted when a grant is revoked. Updates to existing
rows refresh `record_updated_date`; `record_created_date` remains the time the
grant was first recorded.

## Where results are written

Results are written to the `policy_evaluator_results` table in the configured
Moat database. Each row represents one principal/resource grant:

| Column | Description |
|---|---|
| `principal_fq_name` | Fully qualified principal name. |
| `resource_fq_name` | Fully qualified table resource name (`catalog.schema.table`). |
| `platform` | Platform evaluated, configured by `policy_evaluator.platform`. |
| `action` | OPA operation evaluated (`FilterTables`). |
| `bundle_e_tag` | ETag of the bundle that produced the row's last change. |
| `bundle_policy_hash` | Policy hash of that bundle. |
| `active` | Whether the grant is currently allowed; revoked grants are retained with `false`. |
| `record_created_date` | When the row was first created. |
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
  AND action = 'FilterTables'
  AND active = true;
```

## Mapping ACLs to generic roles

`map-acl-roles` assigns each active ACL row to a generic role and stores the
assignment in `roles`. The table has one row
per ACL entry: `policy_evaluator_result_id` references the ACL row's existing
primary key (`policy_evaluator_results.id`), and `role_id` identifies its
role. No role spans platform instances or actions.

Roles are formed by grouping each platform/action's sorted distinct principals
and resources into configured-size buckets. Every mapping in a bucket pair has
at most the configured number of distinct users and resources. Role IDs are
derived from the platform, action, and bucket positions; they are opaque and
may change when ACL changes shift bucket boundaries or when limits change.
Inactive and incomplete ACL rows are not assigned.

The mapper performs ranking, assignment, upsert, and cleanup in SQL; ACL rows
are not loaded into Python. Each run recalculates assignments from active ACLs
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
`policy_evaluator.max_workers`, `role_mapper.max_users_per_role` and
`role_mapper.max_resources_per_role`.
