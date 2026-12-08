# ADR-0027: People reach data only through the API; producers report their writes

- **Status:** Proposed
- **Date:** 2026-12-07
- **Deciders:** TEEHR team
- **Related:** #148 (Phase 6 "Jupyter through the gateway", Phase 7), ADR-0004 (the API as the
  access path), ADR-0013 (system boundary), ADR-0014 / ADR-0016 (jobs, and jobs reporting their
  writes), ADR-0018 (credentials), ADR-0019 (producers write directly), ADR-0020 (service accounts
  as members), ADR-0023 (series inventory), ADR-0026 (layer tiles); VeriRace
  `docs/design/multi-tenant-access.md`

## Context

The warehouse has two ways in: the control plane's API, and Polaris directly. Both of today's
gaps come from the second one.

**The control plane misses producers' writes.** A write through the API, or by one of its jobs,
is recorded in `dataset_writes` (history and attribution, `datasets writes`) and leads to the work
that follows from it (a layer's tiles after a load). Platform producers write `public` directly
(ADR-0019), so none of that happens for them. Incremental runs are fine: ADR-0019 moved them to
Iceberg metadata. The rest is patched with pollers (`v1-refresh-series-inventory` every 6 hours,
`v1-refresh-layer-tiles` daily, `public` only) or not done at all (`datasets writes` is empty for
every `public` dataset).

Jobs already show how to close this. An upload or run job writes its table itself (ADR-0016), then
reports the commit on its grant (`POST /v1/job-grants/writes`: dataset, snapshot, mode, rows,
months, unit, notes). The control plane checks that the table has that snapshot, records the write
against whoever started the job, and treats a repeated report as a no-op. Producers can do the
same: the flows already call the API as `teehr-platform-automation` (inventory, tiles), so
ADR-0019's objection to producers needing an API identity no longer holds.

**People can write directly, which ADR-0004 rejected.** Phase 2 made the API act **as the caller,
with the caller's own token**, so that Polaris sees who reads and writes. Each project role is a
Keycloak realm role (`teehr-project-<name>-<role>`) that Polaris maps to a principal role, and
`write` and `admin` grant write. Any of the realm's tokens is accepted, so a member can write their
project's tables from a notebook with the same token the API uses, skipping the API's rules and its
records. Keeping notebooks to reads while the API writes as the caller would mean telling tokens
apart by client in Keycloak and swapping tokens before every write: fragile, and per-user
machinery in two systems. Jupyter's catalog tokens also still come from the legacy API's broker.

The per-user chain has its own costs:
- realm roles per project, kept in step with membership;
- the `polaris-principal-sync` CronJob;
- a fresh token after every membership change;
- notebooks that depend on Iceberg REST and Polaris, which ties people's code to the table format.

**VeriRace** keeps people out of the lake entirely. The API authorizes the caller from their project
roles, then works with credentials it mints **per scope, not per user** (the request's project, plus
`public` read-only), "the API has already authorized the caller, and the scope is what limits a
mistake". Jobs swap a grant for the same scoped credentials. Producers have their own login limited
to `public`. CI tests the isolation at the catalog and storage level.

The forks: **whether people keep direct catalog access** (and so whether Polaris knows people), and
**how producers' writes reach the control plane**.

## Decision

**People reach data only through the API (web, SDK, CLI, MCP). Polaris knows services and
projects, not people: the control plane acts as a principal per project role, after its own
membership check. Producers keep writing `public` directly and report each commit to the API, as
jobs already do.**

### 1. Producers report their writes

- **A members' version of the job-grant report:** `POST /v1/projects/{p}/datasets/{d}/writes`,
  with the same body as `WriteReport`, for callers with write on the dataset. Same checks: the table
  has that snapshot, and a repeated report is a no-op. The write is attributed to the caller
  (`teehr-platform-automation` for flows).
- **The writer gives the report:** `teehr_core.warehouse`'s writes return what they committed
  (snapshot, mode, rows, months, series added). A flow posts it; a helper in the v1 flows does it
  for every write.
- **The work a write leads to runs where writes are recorded,** for all three ways in (the API's own
  writes, job reports, producer reports): a recorded write marks its timeseries or layer pending,
  and the project's **drain job** does the work:
  - a timeseries' series inventory is refreshed (teehr-core, from the changed months, ADR-0023);
  - a layer's tiles are built (ADR-0026).

  A drain starts as the writer when its project has none going. It sits outside the limit on a
  project's jobs, one per project, so hourly producer writes can't crowd out runs. It takes a
  dataset only once it has had no write for a couple of minutes, so a write in batches is
  followed up once, and it clears the mark unless another write came meanwhile. It ends only
  when nothing is pending; that check and a writer's check for a drain going hold the project's
  row, so no write is left without one. Work that fails stays pending for the next write's drain.
  Uploads gain inventories this way, and every project does, not just `public`.
- `v1-refresh-series-inventory` and `v1-refresh-layer-tiles` are unscheduled, and kept for forced
  rebuilds. A hand fix made outside a flow reports itself the same way (`teehr datasets
  report-write`, or the helper from a notebook), or is picked up by the next forced refresh.

### 2. People use the API only

- **No person holds a Polaris role.** Project roles stay in the control plane's database
  (ADR-0020's membership), with no realm roles and no principal sync. A membership change takes
  effect on the next request, without a new token.
- **Notebooks use the SDK.** `/data` already returns Arrow or Parquet pages (up to 1M rows a
  page), with filters and column selection. Large computations are evaluation runs. If bulk reads
  ever crowd the dashboards, they get their own control-plane deployment, or an export job that
  writes Parquet behind a download URL. Either can be added behind the same API.
- **Notebooks are signed in for the user.** When JupyterHub starts a server, it calls
  `POST /v1/tokens/session` with the user's own access token (it already holds it in auth state)
  and gets a personal token (ADR-0018): the device flow's offline session and `tpat_` secret,
  without the browser step, since the caller is already signed in. It lasts a few days at most and
  is named for JupyterHub. The hub sets `TEEHR_TOKEN` and `TEEHR_API_URL` in the server, which the
  SDK and CLI already read, and revokes the token when the server stops. The token is listed with
  the user's others. If the control plane can't be reached, the server still starts, and `teehr auth
  login` works there as anywhere. This replaces the `POLARIS_*` variables the hub passes today.
- **The legacy `teehr` namespace and its roles are unchanged until cutover,** and retire with the
  legacy API, the broker and direct Jupyter access (ADR-0018). Until then, `teehr-read-only` keeps
  notebook reads of `public` and `platform` working; it goes at cutover.

### 3. Polaris knows projects, not people

- **A principal per project role,** provisioned with the project: `read` (the project's read
  grants, plus read on `public` and `platform`) and `write` (adds the project's write grants). A
  request reaches only its own project and `public` (`refs.py`), so these two cover every request
  and every job. Deleting the project deletes them.
- **The control plane authorizes, then acts as the principal** for the request's scope: reads as
  `read`, writes as `write`. Tokens are cached per principal and refreshed before they expire. Polaris
  still refuses another project's tables and vends storage credentials scoped to the table, so a
  bug in the control plane can't cross projects.
- **Jobs ask for their scope's token on their grant** (`/token`), as now, and get the principal's
  token instead of the caller's. Grants still end with the run, and still record who started it.
- **Producers** (ADR-0020 service accounts that write directly) keep their own Polaris principals,
  granted `public` and `platform` only.
- **Attribution moves to the control plane's records** (`dataset_writes`, runs, uploads, all with
  the caller), and to snapshot summary properties: the API and jobs set `teehr.by` (the caller's
  subject) next to `teehr.producer`, so a snapshot still says who caused it.

## Consequences

- **Positive:**
  - one check for people (the control plane), as VeriRace has it; ADR-0004's rule holds by
    construction;
  - no per-user state in Keycloak or Polaris (realm roles per project, principal sync, fresh
    tokens after a membership change);
  - producers' writes recorded and attributed like every other, with inventories and tiles
    following writes in every project, and two pollers gone;
  - the legacy broker and direct Jupyter access retire without a replacement;
  - the table format becomes internal (ADR-0013): a later move to another format (DuckLake, as
    VeriRace uses) touches the control plane, its jobs and the shared writer, not people's
    notebooks or the access model.
- **Negative / cost:**
  - Polaris no longer sees who; it sees which project. Isolation between people in one project is
    the control plane's alone, and between projects it's the control plane's check plus Polaris's.
  - Reworking Phase 2's per-user path: principals per project role, provisioning and a reconcile
    for existing projects, the jobs' `/token`, and removing realm roles and the principal sync.
  - Notebook users switch to the SDK for reads, and API read capacity has to be watched.
- **Tradeoff accepted:**
  - giving up Polaris-level attribution of people, for one access check and no per-user catalog
    state;
  - a write that skips both the API and the report (a raw Spark write by a producer) isn't
    recorded until someone reports it or forces a refresh. Producers are trusted (ADR-0019).

## Alternatives considered

- **Keep notebook reads direct, writes through the API** (this ADR's first draft). Polaris would
  have to tell tokens apart by Keycloak client (read roles in user-facing clients, write roles only
  in tokens minted for the control plane), with client scopes maintained per project and a token
  exchange before every write. It keeps Phase 2's per-user chain and adds to it, and ties notebooks
  to Iceberg REST.
- **The control plane watches every table's snapshots** instead of producers reporting (also the
  first draft). It sees every commit, hand fixes included, but adds a polling loop over every table
  and a way to tell its own commits from others'. With people out of Polaris, the only direct
  writers left are producers, which run our code and can report.
- **Polaris event listeners.** Polaris 1.8 has them (metastore table, CloudWatch, OpenTelemetry;
  Kafka from 1.9), but its docs list no table-commit event, delivery is best-effort ("not a complete
  audit trail"), and the events can't be read back through an API.
- **One control-plane identity for every project.** Simpler than a principal per project role, but
  then a bug in the control plane's checks could read or write any project. Per-project principals
  keep Polaris as a second check, which VeriRace's per-scope credentials also do.

## Notes

- **To verify before building 4:** how the control plane acts as a principal per project role:
  Polaris's own principals with client credentials (the control plane is `service_admin` and
  creates them), or a Keycloak service-account client per project. Polaris's own principals avoid
  per-project Keycloak clients.
- **Isolation tests, as VeriRace's:** two projects, and each one's principals are refused the other
  project's tables and refused writes to `public`, at Polaris and at storage.
- **Before turning off people's Polaris roles on use1,** check project tables for commits that
  didn't come from the API, its jobs or a producer (notebook writes that would stop working).
- **Order:**
  1. the members' writes report, the writer's return value and the flows' helper;
  2. inventory and tiles run from recorded writes, and the two pollers are unscheduled;
  3. notebooks signed in with a session token;
  4. principals per project role, used by the control plane and its jobs;
  5. people's realm roles and the principal sync removed;
  6. at cutover, `teehr-read-only`, the broker and legacy Jupyter access go.

  1 and 2 stand alone and close the producer gap now; 3 stands alone too.
- Amends ADR-0004 (Polaris sees the project, not the person; the API is the check), ADR-0018 (job
  tokens are the project's; the broker isn't replaced), ADR-0019 (producers report their writes)
  and ADR-0020 (membership no longer reaches Polaris for people).
