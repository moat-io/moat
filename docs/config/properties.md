# Configuration Properties

This document lists all available configuration properties for Moat

## `bundle_generator.static_rego_file_path`
* Type: `string`
* Default: `opa`
* Example: `opa`

The root path containing platform policy folders used for bundle generation.

## `bundle_generator.temp_directory`
* Type: `string`
* Default: `<none>`
* Example: `/tmp/moat-bundles`

The temporary directory for bundle generation.

## `bundle_generator.default_platform`
* Type: `string`
* Default: `trino`
* Example: `trino`

Default platform used when no platform is explicitly provided.

## `common.db_connection_string`
* Type: `string`
* Default: `<none>`
* Example: `postgresql://user:password@localhost:5432/moat`

The database connection string for common operations.

## `common.super_secret`
* Type: `string`
* Default: `<none>`
* Example: `my-secret-key`

A secret value used for common operations.

## `connector.json_file.principals.file_path`
* Type: `string`
* Default: `<none>`
* Example: `/data/principals.json`

The path to the JSON file containing principal data.

## `api.scim.scim_source`
* Type: `string`
* Default: `<none>`
* Example: `identity-provider`

Optional source identifier inserted into the path of all SCIM endpoints, between `/api/scim/v2/` and the endpoint
(for example, `/api/scim/v2/identity-provider/Users`). When omitted, the SCIM paths remain unchanged.

## `api.scim.scim_schema_path`
* Type: `string`
* Default: bundled SCIM API `schema/` directory
* Example: `/opt/moat/scim`

Directory containing SCIM schema JSON files. The bundled default is resolved relative to the SCIM API package, so it
does not depend on the application's working directory.

## `api.scim.scim_schema_file_regex`
* Type: `string`
* Default: `scim_.*_schema\.json`
* Example: `.*\.json`

Regular expression matched against schema filenames in `api.scim.scim_schema_path`.

## `scim.principal_attributes_jsonpath`
* Type: `string`
* Default: `$.'urn:ietf:params:scim:schemas:extension:moatio:2.0:User'.attributes`
* Example: `$.customAttributes`

JSONPath used to extract User attributes into principal attributes. By default, this
reads the `attributes` list from the Moatio User extension.

## `database.database`
* Type: `string`
* Default: `<none>`
* Example: `moat`

The database name.

## `database.host`
* Type: `string`
* Default: `<none>`
* Example: `localhost`

The database host.

## `database.password`
* Type: `string`
* Default: `<none>`
* Example: `password`

The database password.

## `database.port`
* Type: `integer`
* Default: `<none>`
* Example: `5432`

The database port.

## `database.protocol`
* Type: `string`
* Default: `<none>`
* Example: `postgresql`

The database protocol.

## `database.seed_data_path`
* Type: `string`
* Default: `<none>`
* Example: `/data/seed`

The path to seed data for the database.

## `database.user`
* Type: `string`
* Default: `<none>`
* Example: `moat`

The database user.

## `dbapi_connector.attribute_key_key`
* Type: `string`
* Default: `attribute_key`
* Example: `attribute_key`

The key for attribute key in DBAPI connector.

## `dbapi_connector.attribute_value_key`
* Type: `string`
* Default: `attribute_value`
* Example: `attribute_value`

The key for attribute value in DBAPI connector.

## `dbapi_connector.client_type`
* Type: `string`
* Default: `<none>`
* Example: `trino`

The type of DBAPI client.

## `dbapi_connector.data_object_table_column_query`
* Type: `string`
* Default: `<none>`
* Example: `SELECT table_name, column_name FROM information_schema.columns`

The query to get data object table columns.

## `dbapi_connector.fq_name_key`
* Type: `string`
* Default: `fq_name`
* Example: `fq_name`

The key for fully qualified name in DBAPI connector.

## `dbapi_connector.object_type_key`
* Type: `string`
* Default: `object_type`
* Example: `object_type`

The key for object type in DBAPI connector.

## `ldap_client.base_dn`
* Type: `string`
* Default: `<none>`
* Example: `dc=example,dc=com`

The LDAP base DN.

## `ldap_client.host`
* Type: `url`
* Default: `<none>`
* Example: `ldap.domain.com`

The LDAP server host.

## `ldap_client.password`
* Type: `string`
* Default: `<none>`
* Example: `$LDAP_PASSWORD`

The LDAP password.

## `ldap_client.port`
* Type: `integer`
* Default: `<none>`
* Example: `3890`

The LDAP server port.

## `ldap_client.user_base_dn`
* Type: `string`
* Default: `<none>`
* Example: `ou=people,dc=example,dc=com`

The LDAP user base DN.

## `ldap_client.user_dn`
* Type: `string`
* Default: `<none>`
* Example: `uid=admin,ou=people,dc=example,dc=com`

The LDAP user DN.

## `ldap_connector.attr_email`
* Type: `string`
* Default: `<none>`
* Example: `mail`

The LDAP attribute for email.

## `ldap_connector.attr_first_name`
* Type: `string`
* Default: `<none>`
* Example: `givenName`

The LDAP attribute for first name.

## `ldap_connector.attr_groups`
* Type: `string`
* Default: `<none>`
* Example: `memberOf`

The LDAP attribute for groups.

## `ldap_connector.attr_last_name`
* Type: `string`
* Default: `<none>`
* Example: `sn`

The LDAP attribute for last name.

## `ldap_connector.attr_user_id`
* Type: `string`
* Default: `<none>`
* Example: `uid`

The LDAP attribute for user ID.

## `ldap_connector.attr_user_name`
* Type: `string`
* Default: `<none>`
* Example: `cn`

The LDAP attribute for user name.

## `ldap_connector.group_name_regex`
* Type: `string`
* Default: `(.*)`
* Example: `cn=(.*),ou=groups,dc=example,dc=com`

The regex to extract group names from LDAP group DNs.

## `ldap_connector.user_search_base`
* Type: `string`
* Default: `<none>`
* Example: `ou=people,dc=example,dc=com`

The LDAP user search base.

## `ldap_connector.user_search_filter`
* Type: `string`
* Default: `<none>`
* Example: `(objectClass=person)`

The LDAP user search filter.

## `logger.root_level`
* Type: `enum`
* Values: `DEBUG`, `INFO`, `WARN`, `ERROR`
* Default: `INFO`
* Example: `DEBUG`

Sets the log level of the root logger. This applies to all loggers within Moat as they all inherit from the root logger.

## `logger.<name>_level`
* Type: `enum`
* Values: `DEBUG`, `INFO`, `WARN`, `ERROR`
* Default: `INFO`
* Example: `DEBUG`

Sets the log level for a specific logger named `<name>`.

## `opa_authz_provider.policy_file_path`
* Type: `string`
* Default: `<none>`
* Example: `opa/moat/authz.rego`

The path to the OPA policy file.

## `opa_authz_provider.policy_name`
* Type: `string`
* Default: `moat/authz`
* Example: `moat/authz`

The name of the OPA policy.

## `opa_client.hostname`
* Type: `string`
* Default: `localhost`
* Example: `opa.moat.svc.cluster.local`

The hostname of the OPA instance that Moat should connect to.

## `opa_client.path`
* Type: `path`
* Default: `/v1/data/moat/authz/allow`
* Example: `/v1/data/moat/authz/allow`

The path to the OPA API endpoint.

## `opa_client.port`
* Type: `string`
* Default: `8181`
* Example: `8181`

The port of the OPA instance.

## `opa_client.scheme`
* Type: `enum`
* Values: `https`, `http`
* Default: `http`
* Example: `https`

The scheme to use when connecting to OPA. For production deployments, HTTPS should be used.

## `opa_client.timeout_seconds`
* Type: `string`
* Default: `1`
* Example: `10`

The timeout in seconds for OPA client requests.

## `policy_evaluator.batch_size`
* Type: `integer`
* Default: `500`
* Example: `500`

The number of resources sent to OPA's batch endpoint in a single request when
evaluating policy.

## `policy_evaluator.group_profiles`
* Type: `boolean`
* Default: `true`
* Example: `"false"`

When enabled, the policy evaluator groups users and tables that OPA cannot tell
apart into profiles and evaluates one representative and one sample of each.
Set it to `false` when the self-check fails, to evaluate every user against
every table.

## `policy_evaluator.opa`
* Type: `enum`
* Values: `private`, `shared`
* Default: `private`
* Example: `shared`

`private` starts a local OPA (`opa` on the PATH) serving exactly the bundle
being evaluated, and stops it before the results are written. The results then
always match the bundle recorded on them, and the OPA serving Trino takes none
of the load. `shared` queries the OPA configured by `opa_client.*`.

## `policy_evaluator.max_workers`
* Type: `integer`
* Default: `4`
* Example: `8`

The number of OPA batch requests the policy evaluator sends concurrently, in
both `private` and `shared` mode. Size it to the cores available to OPA: more
than that does not go faster. With `shared`, keep it low enough to leave the
OPA serving Trino room for its own requests.

## `policy_evaluator.opa_batch_path`
* Type: `path`
* Default: `/v1/data/moat/trino/batch`
* Example: `/v1/data/moat/trino/batch`

The OPA API path for the batch endpoint used by the policy evaluator's
`FilterTables` requests.

## `policy_evaluator.platform`
* Type: `string`
* Default: `trino`
* Example: `trino`

The platform whose resources are evaluated by the policy evaluator.

## `policy_evaluator.postgres_enable_nestloop`
* Type: `boolean`
* Default: `true`
* Example: `"false"`

PostgreSQL only; MySQL ignores it. `false` runs `SET LOCAL enable_nestloop = off`
in the transactions that merge an evaluation's results and that roll back or
promote a snapshot, so the planner uses hash or merge joins there. The setting
ends with each transaction and never applies to `policy-snapshots gc`, where
nested loops are the fast plan. Benchmarks on the performance dataset found no
gain from turning it off (see [Policy Evaluator](../policy_evaluator.md#performance));
use it when a Postgres instance picks nested loops for the merge.

## `policy_evaluator.snapshot_retention`
* Type: `integer`
* Default: `20`
* Example: `20`

How many of the latest evaluation snapshots `policy-snapshots gc` keeps for
history, diffs and rollback. The active snapshot is always kept as well.

## `policy_evaluator.special_users`
* Type: `string`
* Default: `""`
* Example: `alice,bob`

Comma separated `user_name`s the policy evaluator always evaluates on their
own instead of sharing the result of their profile. Names that appear as
strings in the policy, or that are not lowercase, are already evaluated on
their own; use this for any other user whose access the policy decides by name.

## `role_mapper.max_resources_per_role`
* Type: `integer`
* Default: `500`
* Example: `500`

Maximum distinct ACL resources assigned to one generic role. Must be positive.

## `role_mapper.max_users_per_role`
* Type: `integer`
* Default: `500`
* Example: `500`

Maximum distinct principals assigned to one generic role. Must be positive.

## `trino_client.host`
* Type: `string`
* Default: `<none>`
* Example: `trino.example.com`

The Trino server host.

## `trino_client.port`
* Type: `integer`
* Default: `<none>`
* Example: `8080`

The Trino server port.

## `trino_client.username`
* Type: `string`
* Default: `<none>`
* Example: `trino`

The Trino username.

## `trino_client.password`
* Type: `string`
* Default: `<none>`
* Example: `password`

A password used when connecting to Trino with basic auth.

## `trino_client.jwt_token`
* Type: `string`
* Default: `<none>`
* Example: `rbg...dnc`

A JWT token used to authenticate with Trino. If this is supplied, then password is ignored

## `trino_client.ssl_verify`
* Type: `bool`
* Default: `true`
* Example: `true|false`

If set to false, disables SSL hostname verification

## `workflow.broker_url`
* Type: `string`
* Default: `redis://localhost:6379/0`
* Example: `redis://moat-redis:6379/0`

The Celery broker that queues workflow runs.

## `workflow.history_retention_hours`
* Type: `integer`
* Default: `720` (30 days)
* Example: `"1"`

How long workflow run history is kept, in hours. The `clean_up_workflow_history`
action (run daily by default) deletes finished runs older than this, with their
steps. Queued and running runs are never deleted.

## `workflow.scheduler`
* Type: `enum`
* Values: `native`, `kubernetes`
* Default: `native`
* Example: `kubernetes`

`native` has Celery beat start `cron` and `interval` workflows.
`kubernetes` leaves `cron` workflows to CronJobs printed by
`cli render-workflow-cronjobs`.

## `workflow.workflows`
* Type: `map`
* Default: `refresh_bundle` every minute, `clean_up_bundles` hourly and `clean_up_workflow_history` daily
* Example: see `moat/config/config.yaml`

Workflows by name, each a `trigger` and a list of `steps`. Setting this
replaces the defaults, so keep a `refresh_bundle` workflow when overriding it.
See [Workflows](../workflow.md).
