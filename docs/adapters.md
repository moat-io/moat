# Access-control adapters

Moat's access-control synchronizer applies an existing ACL snapshot to an
external RBAC system. It reads active `(principal, resource, action)` rows from
`policy_evaluator_results`; it does not query OPA or evaluate policy. The
adapter contract is the foundation for database plugins; it does not include a
built-in Postgres adapter.

The synchronizer groups principals that have identical effective access into
one Moat-owned role, then reconciles roles, memberships, and grants in the
target. The existing `roles` table is not used for this: its bucketed mappings
do not guarantee identical entitlements. Adapter role names are deterministic
hashes of their entitlement sets and use the configured `role_prefix`.

## Installing an adapter plugin

An adapter is a Python package that depends on the Moat runtime and registers
its class through the `moat.adapters` entry-point group. For example, a plugin's
`pyproject.toml` can contain:

```toml
[project.entry-points."moat.adapters"]
postgres = "moat_adapter_postgres:PostgresAdapter"
```

Install the package in the same environment as Moat. Installing a plugin does
not activate it: Moat loads only the adapter named by the platform's config.
The factory also accepts adapter subclasses imported into the process, which is
useful for built-in adapters and tests.

## Implementing `AdapterBase`

Subclass `AdapterBase` and set `ADAPTER_NAME`, `CONTRACT_VERSION` (currently
`1`), and `COLUMN_MODE`. Implement the target-specific lifecycle and state
operations:

| Member | Contract |
|---|---|
| `connect()` / `close()` | Open and release target resources for one sync. |
| `get_principals()` | Return the target user/login names that Moat may add to roles. These must match active Moat `user_name` values. |
| `get_resource_columns(resource)` | Return the target table's complete column-name set, or `None` if the table is absent. `resource` is `catalog.schema.table`. |
| `get_state(role_prefix)` | Read only Moat-owned roles with that prefix, their memberships, and their grants as an `AccessState`. |
| `apply(changes)` | Apply the ordered `Change` list. Implement `REPLACE_GRANT` atomically where possible, especially when changing between table-wide and column grants. |

The shared types are in `adapters.models`: `AccessState`, `Grant`,
`Membership`, `Change`, `ChangeType`, and `ColumnMode`. A `Grant` contains a
role, privilege, three-part resource, and optional column set (`None` means
the whole resource). The synchronizer maps `FilterTables` table rows to
`SELECT`. Table ACL rows use `catalog.schema.table` resources; column ACL rows
use `catalog.schema.table.column` resources and the `SelectFromColumns` action.
The synchronizer consumes those rows but does not produce column ACLs, so a
separate source must supply them when column-level enforcement is needed.

### Column-enforcement modes

- `ColumnMode.GRANT`: the adapter can grant access to selected columns. Moat
  withholds ingested columns without an active `SelectFromColumns` ACL row and
  asks the adapter for the complete target column set to calculate the
  permitted set. Columns not ingested by Moat are not considered restricted.
- `ColumnMode.NONE`: the adapter cannot enforce column restrictions. If any
  ingested column is withheld, Moat withholds the entire table grant rather
  than granting the table unrestricted.

If no columns are ingested for a table, the synchronizer creates a table-wide
grant. If columns are ingested, any column without an active
`SelectFromColumns` row is withheld; if no ingested columns are allowed, no
grant is created. The policy evaluator writes `FilterTables` rows only, so
column ACL rows must be populated separately before synchronization.

### Adapter-specific settings

The synchronizer loads its settings from `sync_controller.<platform>`, including
the adapter type, `role_prefix`, and `dry_run`. An adapter loads its own
connection settings from `adapter.<platform>` using an adapter-specific
`AppConfigModelBase` subclass. Keeping these prefixes separate lets the
controller and plugin own their configuration independently. The factory passes
only `platform` to the adapter constructor; the adapter is responsible for
loading and validating its own settings.

```yaml
sync_controller.reporting_db.type: postgres
sync_controller.reporting_db.role_prefix: moat_
sync_controller.reporting_db.dry_run: true
# The installed adapter defines its connection settings under this prefix.
adapter.reporting_db.host: postgres.example.net
adapter.reporting_db.port: 5432
adapter.reporting_db.database: analytics
```

Here `reporting_db` is the ACL platform name and `postgres` is the plugin's
registered adapter name. Keep the prefix at most 31 characters; it must start
with a lowercase letter and contain only lowercase letters, digits, or
underscores. The hash suffix is 32 characters so generated role names fit
PostgreSQL's 63-byte identifier limit.

## Running a synchronization

Define a manually triggered workflow for the platform:

```yaml
workflow.workflows:
  sync_reporting_db:
    trigger: {type: manual}
    steps:
      - action: sync_access
        args: {platform: reporting_db}
```

Defining `workflow.workflows` replaces the default workflows, so retain the
normal bundle-refresh and cleanup workflows in the configuration as needed.

Run it directly with:

```bash
python -m cli.src.cli run-workflow --name sync_reporting_db
```

The configured `sync_controller.reporting_db.dry_run` value controls whether
changes are applied; it defaults to `false`. Set it to `true` to report planned
changes only. The workflow action can also override this setting with an
optional `dry_run` argument.

Schedule `sync_access` after the process that populates the platform's ACL
rows. Running `evaluate_policy` alone supplies table-level `FilterTables` rows;
it does not supply the column-level rows required for column restrictions.

Only principals that are active in Moat and reported by the target adapter are
added as members. The synchronizer ignores target roles and grants outside the
configured Moat-owned prefix. It applies additions before removals and logs
the outcome as an `access_sync` event; a failed apply raises so the next run
can reconcile from actual target state.

## Contract tests

Moat provides `assert_adapter_contract` in
`adapters.testing.adapter_contract` for plugin authors. It creates a role,
applies one grant and membership, checks read-back and idempotence, and cleans
up afterward. Run it only against a disposable test database and supply a
principal and resource safe for the test adapter to modify.
