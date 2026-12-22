# Release Notes

## 0.40.1

### Fixes

- Deleting a SCIM user now also deletes their attributes and group memberships, which are linked by name rather than a
  foreign key and were left behind, so a later user with the same name no longer inherits them.

## 0.40.0

### Features

- Resource rows now have a detail drawer with type-specific object details, record dates, attribute pills and attribute
  history. Table resources show their platform, database, schema and table name.

## 0.39.0

### Features

- The principal detail drawer is redesigned as cards: a header with the principal's initials, name, email, status
  and source, then separate cards for identity details, record details, attributes and attribute history.
- Identifiers (external ID, Moat user ID, Entra object ID) are shown in a monospace font so they read and copy exactly.
- Attribute history leads with the relative time ("3 hours ago") and shows the full timestamp beneath it.
- A principal with no attributes or no attribute history shows a message instead of an empty section.

## 0.38.0

### Features

- The principal detail drawer now displays the user name and presents external ID, Moat user ID, Trino username, Entra object ID, and Redshift username in a separate identity-details section.
- The principal detail drawer shows when each principal record was created and last updated.

### Fixes

- Trino username, Entra object ID, and Redshift username are omitted from identity details when their values are null.
- Missing or malformed bearer authorization headers now return HTTP 400 instead of an unhandled server error.
- Principal source badges preserve the source type's configured casing.

## 0.37.0

### Features

- `GET /Users` supports SCIM `eq` filters on `externalId`, `userName`, `email` and
  `active`, alongside the existing `startIndex` and `count` pagination parameters.
  String comparisons are case-insensitive; invalid or unsupported filters return
  `400`. See [SCIM provisioning](provisioning/scim.md#user-list-query-parameters).

## 0.37.0

### Features

- `GET /Users` supports SCIM `eq` filters on `externalId`, `userName`, `email` and
  `active`, alongside the existing `startIndex` and `count` pagination parameters.
  String comparisons are case-insensitive; invalid or unsupported filters return
  `400`. See [SCIM provisioning](provisioning/scim.md#user-list-query-parameters).

## 0.36.0

### Features

- **OIDC login for the UI** (optional, `oidc.enabled`): works with any OIDC provider; Keycloak, Okta and
  Microsoft Entra ID are documented. Signed-out users are redirected straight to the IdP and Moat never asks for a
  password, so users with an IdP session are signed in without a prompt. Logging out ends the IdP session and lands
  on a new Moat sign-in page, whose carousel introduces Moat's bundles, grants, workflows and MCP server. APIs under `/api/` keep their own authentication.
- **Viewer, privileged and administrator roles**, enforced on the server: viewer sees everything outside the Admin
  menu without downloads, privileged adds CSV/bundle downloads and the Admin pages, administrator gets everything.
  The Admin menu and download buttons are hidden from roles without them.
- **Roles from IdP groups**: membership of `moat-viewer`, `moat-privileged` or `moat-administrator`, read from a
  `groups` claim (Okta, Keycloak) or a `roles` claim (Entra ID app roles). A user with none is refused with a 403
  that names the roles to ask for.
- **Role menu** at the top of every page: a user with several roles starts with the lowest (viewer, when they have
  it) and switches up when they need to. The choice lasts until they log out; the next sign-in starts with the
  lowest role again.
- **Group changes reach Moat within 15 minutes**: a signed-in user is re-checked silently with the IdP, and an
  ended IdP session starts an ordinary sign-in instead of an error.
- UI errors (403, 404, ...) render as a page instead of JSON.
- `scripts/run_local_keycloak.sh` and `scripts/run_local_okta.sh` run the UI from the repo with the login on, and
  `docs/oidc.md` walks through testing with Keycloak and a free Okta org.

### Configuration Changes

- New `oidc.*` settings: `enabled`, `issuer`, `client_id`, `client_secret`, `redirect_uri`, `scopes`,
  `role_claim` (space separated, default `groups roles`), `viewer_role`, `privileged_role` and
  `administrator_role` (the IdP group or app role names), `session_refresh_seconds` (default 900, `0` never) and
  `role_key`.
- `config.yaml` and `config.docker.yaml` add the `oidc.*` block with the login off and
  `oidc.role_key: "$MOAT_ROLE_KEY"`.
- New `config.oidc.yaml`, `config.oidc.local.yaml` and `config.oidc.okta.local.yaml` switch the login on for local
  runs.
- The Keycloak dev realm (`docker/keycloak/moat_realm.json`) adds the `moat-*` groups, a `groups` claim mapper for
  `moat-client` and a Moat login theme.
- The config loader accepts unquoted `true` / `false`.
- New dependency: `flask-pyoidc`.

### Breaking Changes

- **Without OIDC the UI no longer gives everyone administrator access.** Everyone starts as a viewer; the Admin pages
  and downloads need the privileged or administrator role, chosen in the role menu with the key in `oidc.role_key`.
  Set `MOAT_ROLE_KEY` (or `oidc.role_key`) on deployments without OIDC; while it is unset, everyone stays a viewer.
## 0.35.1

### Fixes

- SCIM User and Group resources now use Moat-generated UUID4 values for `id` on POST, consistently resolve GET, PUT, and DELETE paths by `source_uid`, and return `409` for duplicate `externalId` or fully qualified name values. PUT requests for missing resources now return `404`.

## 0.35.0

### Features

- **`map_roles` workflow action**: maps the current ACL grants to roles, the same
  mapping as `cli map-acl-roles`, as a workflow step. The step's result in the run
  history gives the number of role assignments inserted or updated and deleted. It
  makes no OPA calls; it works from the grants `evaluate_policy` stored.

### Changes

- **Faster role mapping**: the foreign key from `roles` to `policy_evaluator_results`
  is dropped by a database migration. Its per-row check made the first mapping of 8M
  grants on the local performance dataset take 20 minutes; it now takes under 3. The
  role rows of revoked grants are deleted by the next `map_roles` instead of by
  `ON DELETE CASCADE`.

### Configuration Changes

- The `refresh_bundle` workflow in `config.local.yaml`, `config.docker.yaml` and
  `config.docker.performance.yaml` now runs `map_roles` after `evaluate_policy`, also
  only when the bundle changed (`when: bundle_change`).
- The same configs add a `map_roles` workflow at half past every hour. It catches up
  when a `refresh_bundle` run evaluated policy but failed before `map_roles`, since
  later runs skip both steps while the bundle is unchanged.

## 0.34.0

### Features

- **Workflows page Refresh button**: reloads the runs table on demand, keeping the
  search, status filters, page, scroll position and expanded runs.

### Changes

- The Workflows runs table now refreshes itself every two minutes. It used to refresh
  every 5 seconds while a run was queued or running and every 30 seconds otherwise.

### Fixes

- **Principal detail drawer**: it now dims the page and closes on a click outside, like
  the policy drawer. Loading the principal's details re-initialised Flowbite, which
  replaced the open drawer and removed its backdrop.

## 0.33.1

### Fixes

- Existing principals and groups with a NULL `source_uid` are assigned a UUID by
  a database migration.

## 0.33.0

### Features

- SCIM User and Group list endpoints now include all stored principals and groups,
  including records created by non-SCIM sources.

### Configuration Changes

- The default `scim.principal_attributes_jsonpath` now reads attributes from the
  Moatio User extension schema, so Moatio attributes are extracted when this setting
  is not explicitly configured.

### Breaking Changes

- SCIM User and Group listings are no longer limited to records created through SCIM.
  Clients that expect only SCIM-managed resources should account for records from
  other sources in list responses.

## 0.32.0

### Features

- **Policy evaluator snapshots (ETag versioning)**: every evaluation stores the grants
  its bundle allowed as a compressed Roaring bitmap in `policy_evaluator_snapshots`,
  in the same transaction as the results, so a failed run leaves nothing behind. Any
  retained snapshot can be read back in full and compared with any other. See
  [Policy Evaluator](policy_evaluator.md#snapshots-and-rollback).
- **`policy-snapshots` CLI**: `list`, `diff A B [--details]`, `rollback ID`, `promote`
  and `gc`. Rollback writes only the rows that differ and pins the snapshot, so later
  evaluations are stored but not applied until `promote`. Role mappings are refreshed
  after a rollback and after a promote.
- **Admin → ETag Comparison** (`/etags/`): pick any two retained snapshots, by bundle
  ETag and date, to see the added, removed and unchanged grant counts and page through
  the added or removed grants. Defaults to what the latest evaluation changed, and the
  URL can be bookmarked.
- **Benchmark script**: `moat/src/_scripts/benchmark_policy_snapshots.py` times merges,
  history, diff, rollback and gc at scale, with `--trace` for slow statements and
  `--pg-set` for Postgres settings.
- **Workflows page**: the runs table refreshes itself (every 5s while a run on screen
  is queued or running, otherwise every 30s) without adding browser history or losing
  scroll position or expanded rows. Expanding a run reloads its steps each time. Runs can
  be filtered by status toggles, and searched by `#id`; clicking a workflow name or graph
  box, a status badge, or `← #id` filters the runs to match. The graph and definitions
  fold into a collapsible section (remembered per browser), the runs table has a sticky
  header, long errors are clipped to two lines with the full text in the expanded row,
  and the graph is readable in dark mode.
- **Pagination always visible**: the "Showing x - y of n" bar and the page footer
  (copyright, environment and versions) are pinned to the bottom of the window on every
  table, including ETag Comparison.
- **Policies view** gains search (name and path), sortable names, pagination with a
  rows-per-page selector, and loading placeholders.
- **Sidebar** links are real URLs (middle-click opens a new tab), update the address bar,
  and highlight the current view. Each view sets the browser tab title.

### Performance

- Merging an evaluation is much faster. On a default-configured Postgres 16 in a 4 GB
  VM, the 8M-grant performance dataset now merges in 4-8 minutes; before this release,
  re-evaluating even a 1M-grant dataset did not finish within 20 minutes. Unchanged grants are never rewritten, staged rows are
  loaded in index order, and every temp table is indexed. See
  [Policy Evaluator](policy_evaluator.md#performance).
- Per-request OPA client logging (request payloads and responses) moved from `INFO` to
  `DEBUG`, so a policy evaluation no longer writes a log line per batch request.

### Fixes

- **Duplicate results from overlapping evaluations**: an `evaluate-policy` CLI run
  overlapping a workflow evaluation could insert duplicate rows. Evaluations, rollbacks
  and gc now lock their platform's row in `policy_evaluator_state`, and grants have a
  unique key.
- **Policies view**: refreshing or bookmarking it returned an unstyled page fragment
  (Bundles too); search did nothing; and the policy viewer was editable and sent the
  whole policy in a response header, which could fail with a 502 for large policies.
- **Bundles view**: column sorting returned 404.
- **Tables**: the density toggle only resized the headers; column counts and empty-state
  widths were wrong on Bundles, Policies, ACLs and Resources; and "Clear filters" and
  the search clear button each sent two requests that could return out of order,
  leaving stale results on screen.
- **Other UI**: the policy code editor ignored the light/dark toggle, the success toast
  never reappeared once dismissed, and workflow runs could not be expanded from the
  keyboard.
- **UI accessibility**: footer contrast in dark mode, labels for the theme toggle and
  sort controls, `aria-sort` on sorted columns, a working breadcrumb Home link, and
  "Loading…" in the detail drawer instead of the previous row's content.
- **Workflows**: a skipped run is shown in neutral grey (only failures are red), "Last
  run" uses the start time like the runs table, and the empty state no longer says runs
  are "ingested".

### Configuration Changes

- `policy_evaluator.snapshot_retention` (default `20`): snapshots kept by
  `policy-snapshots gc`, besides the active one.
- `policy_evaluator.postgres_enable_nestloop` (default `true`): Postgres only. `false`
  disables nested-loop joins in the merge, rollback and promote transactions; `gc` is
  never affected. Benchmarks found no gain from turning it off, so only do so if a
  Postgres instance picks slow nested-loop plans for the merge.

### Dependencies

- Added `pyroaring==1.0.3` for the snapshot bitmaps.
- Removed the `moment` npm package; timestamps are formatted with the browser's `Intl`
  APIs in one format (`YYYY-MM-DD HH:mm:ss +HH:MM`), ACLs included.
- The UI no longer loads the Inter font from Google Fonts, so it works without internet
  access. It uses the system font unless Inter is installed locally.

### Breaking Changes

- **`policy_evaluator_results` holds only current grants.** The `active` column is
  gone; a revoked grant is deleted (with its role mapping) and kept in the new
  `policy_evaluator_grants` table for history. A returning grant gets its original id
  back and a new `record_created_date`. Queries filtering on `active = true` must drop
  that condition.
- **ACL API** (`GET /api/acls/v1`): revoked grants are no longer returned, `access` is
  always `true`, and `sort_by=access` is no longer accepted (400).
- **ACL view**: the Access column is removed, as every listed grant is current.
- `policy_evaluator_results.id` is no longer generated: it is the grant's id in
  `policy_evaluator_grants`.
- **Bundles view**: the first column is now labelled **Updated** (it always showed the
  last-updated date) and sorts in both directions. Newest first is still the default,
  now written as `sort_ascending=false` in the URL; bookmarks saved before this release
  carry `sort_ascending=true` and will list the oldest bundles first.
- **Unused UI files removed**: `principals-table-tags-modal.html`, `policy-detail.html`,
  `table-detail-modal.html`, `scripts.html` and `js/constants.js`. This only matters if
  you override or extend Moat's templates.

### Upgrade Notes

- Migration `7ab53f5a1b04` copies every existing result row, revoked ones included,
  into `policy_evaluator_grants` with the same id, so role mappings stay valid. It then
  deletes revoked rows from `policy_evaluator_results` and turns the current grants into
  each platform's first snapshot. Earlier history was never recorded and cannot be
  recovered.
- The migration fails if `policy_evaluator_results` holds the same
  platform/action/principal/resource twice; remove duplicates first.
- Verified on PostgreSQL. On MySQL 8.0 the unit tests and the migration's upgrade and
  downgrade pass; the migration drops and re-creates the `roles` foreign key around the
  change to `policy_evaluator_results.id`, which MySQL otherwise rejects (error 1833).
  The evaluator has not been run against MySQL at scale.

## Unreleased

### Features

- **Advanced filtering**: the principals and resources views gain a filter panel with
  facets built from live data - source, platform, object type, active status and
  attribute key/value. Values within a facet are OR'd; different facets are AND'ed.
  Applied filters show as removable chips, and attribute pills in the table are
  clickable to filter by them. See [User Interface](ui.md).
- **CSV download honours the filters**: `/principals/download` and
  `/resources/download` now accept the same query parameters as the table and run the
  same query, so the export always matches what is on screen. Pagination is not
  applied - the export is the whole result set.
- **Filter state in the URL**: filters, search, sort and page are pushed to the address
  bar, so a filtered view can be bookmarked, shared and refreshed.
- **MCP server documentation**: how to expose an endpoint as a tool, how to start the
  server and how to register it with a client. See [MCP Server](mcp.md).
- **UI**: row detail now opens in a side drawer rather than a modal; tables gain sticky
  headers, a rows-per-page selector, a density toggle, loading indicators, skeleton
  rows and proper empty states; `/` focuses search and `Esc` clears it.

### Fixes

- **User entitlements API returned 500** (`GET /api/entitlements/v1/users`). It passed
  `source_type` to a repository method that did not accept it. As this is the only
  endpoint tagged `mcp`, the MCP server's only tool was non-functional.
- **Multi-term search was broken**: terms were AND'ed against a single joined attribute
  row, so a search such as `finance admin` could never match. Each term is now matched
  with a correlated `EXISTS`.
- **Resources sort control raised `KeyError`**: it sorted on `databases.database_name`,
  a column that does not exist. It now sorts on `fq_name` and toggles direction.
- **Bundles sort control did nothing**: its `hx-target` named `#opa-bundles-table`,
  which is not present in the page.
- **Attribute filters containing a colon were corrupted** by splitting on every colon
  rather than the first.
- Removed a dead `scope=schemas` branch in the resources view that called a
  commented-out controller method.
- Fixed an unparseable class on `<body>` (`dark:bg-gray-900bg-gray-50`).

### Dependencies

- `fastmcp` and `httpx` are now declared in `requirements.in`; they were imported by
  `moat/src/mcp_serve.py` but never declared.
- Front end upgraded to **htmx 2**, **Tailwind CSS 4** and **Flowbite 4**.
  - Tailwind 4 is configured in CSS; `moat/ui/tailwind.config.js` has been removed and
    its contents moved into `moat/ui/css/input.css`.
  - Flowbite's JS is now imported from npm instead of a vendored copy in
    `moat/ui/js/flowbite.js`, keeping its JS and CSS versions in step.
  - `apexcharts` and the unused `moat/ui/js/charts.js` have been removed.

### Breaking Changes

- The resources CSV export gains an `active` column, so the header is now
  `fq_name,platform,object_type,active,attributes`. Any downstream parser that pins
  column positions needs updating.
- `GET /principals/<id>/history-modal` is now `GET /principals/<id>/detail` and renders
  the drawer contents (identity and attributes as well as history).

## 0.31.0

### Features

- Added the Moatio SCIM User extension schema with Moat-specific identity fields
  and structured user attributes. SCIM users can now provide attributes as a
  list of `Key`/`Values` entries.
- SCIM ServiceProviderConfig and ResourceTypes responses now include URLs
  that respect the configured source-specific `url_prefix`.
- SCIM User and Group resources now support the source-owned `externalId`, which
  is stored separately and returned unchanged. SCIM User GET responses are rebuilt
  from normalized principal data, and a PUT to a missing User or Group creates it.

### Configuration Changes

- The bundled SCIM schemas now live in `moat/src/apis/scim2/schema`, and the
  default `api.scim.scim_schema_path` resolves to that package directory.
- The default `scim.principal_email_jsonpath` is now `$.email`.

### Breaking Changes

- SCIM POST and PUT requests no longer control the resource `id`; Moat generates
  and returns the ID. Clients should use `externalId` for their own identifier.
- SCIM payloads using the previous multi-valued `emails` field must provide a
  single `email` string or configure `scim.principal_email_jsonpath` for their
  payload shape. The default SCIM User schema now defines `email` instead of
  `emails` and no longer defines `entitlements`.
- Deployments relying on the old default schema directory must use the new
  bundled path or configure `api.scim.scim_schema_path` explicitly. The bundled
  default schemas have moved from `moat/config` to
  `moat/src/apis/scim2/schema`.

## 0.21.0

### Major Features

- **MySQL Support**: Added MySQL as a backend database option alongside PostgreSQL. Users can now choose between PostgreSQL and MySQL based on their infrastructure requirements.

### Breaking Changes

- **Database Schema Recreation Required**: Due to significant changes in the database schema to support multiple database backends, **all existing PostgreSQL databases must be recreated**. Please backup your data before upgrading and follow the migration guide in the deployment documentation.

### Configuration Changes

- New configuration files added:
  - `moat/config/config.docker.mysql.yaml` - MySQL Docker configuration
  - `moat/config/unittest/config.mysql.yaml` - MySQL unit test configuration
  - PostgreSQL unit test config moved to `moat/config/unittest/config.postgres.yaml`

#### bundle_generator.static_rego_file_path
This configuration option now has the `platform` value appended in code, so this should be removed:
- **Existing:** `bundle_generator.static_rego_file_path: "/opt/moat/opa/trino"`
- **New:** `bundle_generator.static_rego_file_path: "/opt/moat/opa"`

### Database Changes

- Consolidated all migrations into a single migration: `cd68c92b9b9c`
- Added database-agnostic array and datetime handling
- Enhanced merge functionality to support both PostgreSQL and MySQL
- Improved history table implementation for cross-database compatibility

### Testing

- Added MySQL unit test fixture
- Updated all repository and service tests to work with both database backends

### Documentation

- Updated deployment documentation with MySQL setup instructions
- Updated developer setup guide with MySQL configuration
