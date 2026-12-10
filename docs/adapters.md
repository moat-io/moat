# Access-control adapters

Moat can synchronize the ACL snapshot produced by the policy evaluator into an
external RBAC system. The adapter contract is the foundation for database
plugins; it does not include a built-in Postgres adapter.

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
the whole resource). The synchronizer currently maps `FilterTables` to
`SELECT`; evaluated column rows are represented as four-part resource names.

### Column-enforcement modes

- `ColumnMode.GRANT`: the adapter can grant access to selected columns. Moat
  withholds restricted or unevaluated ingested columns and asks the adapter
  for the complete target column set to calculate the permitted set. Columns
  not ingested by Moat are not considered restricted.
- `ColumnMode.NONE`: the adapter cannot enforce column restrictions. If any
  ingested column is withheld, Moat withholds the entire table grant rather
  than granting the table unrestricted.

The policy evaluator's `policy_evaluator.evaluate_columns` option is disabled
by default. Enable it for the target platform before syncing column-level
entitlements; without evaluated column rows, ingested columns fail closed and
are withheld.

### Adapter-specific settings

The synchronizer passes a `SyncControllerConfig` containing the adapter type,
`role_prefix`, and `dry_run`. An adapter can load its own connection settings
from the same `adapter.<platform>` config prefix using an adapter-specific
`AppConfigModelBase` subclass.

```yaml
adapter.reporting_db.type: postgres
adapter.reporting_db.role_prefix: moat_
adapter.reporting_db.dry_run: true
# The installed adapter may define additional keys under this prefix.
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

Run once from the CLI:

```bash
cli.py sync-access --platform reporting_db --dry-run
cli.py sync-access --platform reporting_db
```

`--dry-run` reports changes without applying them. Without that option, the
configured `adapter.<platform>.dry_run` value is used.

The same action can be scheduled in a workflow after evaluation:

```yaml
workflow.workflows:
  refresh_reporting_access:
    trigger: {type: cron, cron: "0 3 * * *"}
    steps:
      - action: evaluate_policy
      - action: sync_access
        args: {platform: reporting_db}
```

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
