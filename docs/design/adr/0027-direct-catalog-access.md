# ADR-0027: Direct catalog access: the control plane sees every commit; people read directly and write through the API

- **Status:** Proposed
- **Date:** 2026-12-07
- **Deciders:** TEEHR team
- **Related:** #148 (Phase 6 "Jupyter through the gateway", Phase 7), ADR-0004 (the API as the
  write path), ADR-0013 (system boundary), ADR-0018 (credentials), ADR-0019 (producers write
  directly; change detection from Iceberg metadata), ADR-0020 (service accounts as members),
  ADR-0023 (series inventory), ADR-0026 (layer tiles)

## Context

The warehouse has two ways in: the control plane's API, and Polaris directly. They have two
problems, and both come from the second way.

**The control plane misses commits it didn't make.** A write through the API records a
`dataset_writes` row (history, attribution, `datasets writes`) and leads to work that follows from
it: a layer's tiles are built after a load, and a timeseries' series inventory goes stale. Platform
producers write `public` directly (ADR-0019), so none of that happens for them. Incremental runs
are already fine: ADR-0019 moved them to Iceberg metadata. The rest is patched with pollers or not
at all:

- `v1-refresh-series-inventory` every 6 hours and `v1-refresh-layer-tiles` daily, for `public`
  only;
- `datasets writes` is empty for every `public` dataset;
- nothing at all for a fix made by hand, a copy notebook, or a write to a project's table from
  outside the API.

**People can write directly, which ADR-0004 rejected.** A project member's role reaches Polaris as a
realm role (`teehr-project-<name>-<role>`), and Polaris's mapper turns any `teehr-*` realm role in
a token into the principal role of the same name. A `write` or `admin` member's principal role
grants write, and Polaris accepts any of the realm's tokens with the `account` audience. So a member
can write their project's tables from Spark in Jupyter, or with the token of any client they sign
in to, skipping the API's schema rules and its records. The API can't avoid that by itself: it
writes **as the caller, with the caller's own token** (Phase 2, `tables.py`), so that token has to
carry write.

**Jupyter's catalog credentials come from the legacy API's broker** (`/auth/polaris-token`,
through `teehr-iceberg-authmanager`). ADR-0018 left them there, to be retired with the legacy API.

The forks: **how the control plane learns of commits it didn't make** (writers report them, Polaris
pushes events, or the control plane watches the tables), and **how to keep people's direct access
to reads** while the API still writes as them.

Two things were checked:

- **Polaris events (1.8.0, ours).** Polaris has event listeners (`polaris.event-listener.types`:
  the metastore's `events` table, CloudWatch, OpenTelemetry; Kafka from 1.9). Its docs list no
  table-commit event, delivery is asynchronous and best-effort ("not a complete audit trail"; a
  listener that fails loses the event), and the `events` table has no read API. They can't be the
  record.
- **Commit attribution.** teehr-core's writer puts `teehr.producer` in each snapshot's summary
  (ADR-0019). Iceberg doesn't record who committed, so a write that skips the writer (raw Spark)
  can't be attributed from the table.

## Decision

**The control plane watches every registered table's snapshots and treats a commit it didn't make
like one it did. Direct catalog access is for reading: only the control plane's own tokens, and
producer service accounts, carry write. Notebooks get their catalog tokens from the control
plane.**

### 1. Watching commits

- **What:** for every registered dataset, the table's current snapshot, compared with the last one
  the control plane has seen (a new column on `datasets`, `seen_snapshot_id`).
- **How:** a loop in the control plane (one at a time: a Kubernetes CronJob in the control-plane
  image, every minute or two) loads each table's metadata through Polaris as the control plane.
  One metadata read per table; a few hundred tables a minute is light. Loading a table changes
  nothing.
- **For each snapshot it hasn't seen,** oldest first, back to the last one it saw (or the oldest
  still kept, if expiry passed it):
  - a snapshot an API write already recorded (`dataset_writes.snapshot_id`) is marked seen and
    nothing more;
  - a `replace` (sort, compaction) changes no rows and is skipped, as runs already skip it;
  - any other is recorded as a write: `source = catalog`, the operation and the rows added and
    deleted from the snapshot's summary, the months from teehr-core's change detection, and
    `written_by` from the summary (`teehr.producer`; or `teehr.by`, a new property the writer
    would set with the caller's subject when a person writes through it), else `unattributed`.
- **Then the work a write leads to,** the same for an API write and a watched one, so it lives in
  one place:
  - a timeseries' series inventory is refreshed (a job, from the changed months, ADR-0023);
  - a layer's tiles are built (ADR-0026), once the layer has had no new commit for a few minutes,
    so a write in batches builds once;
  - anything later that depends on a dataset changing hooks in here.
- **It replaces** `v1-refresh-series-inventory` and `v1-refresh-layer-tiles` (kept, unscheduled,
  for a forced rebuild), and gives every project, not just `public`, current inventories and
  tiles.
- **The API's own write records stay** for what only the API knows (the unit the values arrived
  in, the filter, notes such as crosswalk keys not found). A watched write has none of those.
- **Polaris events can be added later as a hint** that makes the watcher check one table sooner.
  The watch stays the record.

### 2. Direct access is for reading

- **Write roles reach Polaris only in tokens minted for the control plane.** The realm's
  user-facing clients (the web app, `jupyterhub`, the docs client) stop carrying every realm role
  (Keycloak `fullScopeAllowed` off) and carry only read roles: each project's
  `teehr-project-<name>-read`, `teehr-read-only` and the legacy `teehr` roles until cutover.
  A `write` or `admin` member also holds the project's `read` role (the write and admin roles
  become composites that include it), so their tokens still read.
- **The control plane writes with its own token for the caller:** it exchanges the caller's token
  (as it already does for job grants, ADR-0018) for one issued to its own client, whose scope
  includes the write roles, and caches it per caller. Polaris then sees the same user, with write.
  Jobs and personal tokens already act through the control plane's sessions.
- **Provisioning keeps the scope current:** creating a project adds its `read` role to the
  user-facing clients' scope (a client scope the control plane maintains, as it already maintains
  realm roles), and deleting the project removes it.
- **Producers are unchanged:** service accounts (ADR-0020) are confidential clients of their own,
  whose tokens carry their roles.
- So a person can read, from a notebook, every project they belong to plus `public` and
  `platform`, and no others, as today. They write through the API: the SDK from a notebook, an
  upload for large files. Polaris refuses a direct write, whatever the client.

### 3. Notebook credentials from the control plane

- JupyterHub's spawner asks the control plane for a **notebook session** with the user's login
  token: a delegated session (ADR-0018) of a new kind, `notebook`, read-scoped, ending when the
  JupyterHub session ends (or after a cap).
- `teehr-iceberg-authmanager` points at a control-plane endpoint with the broker's contract (a
  session secret in, a short-lived access token out), so Spark and PyIceberg in a notebook ask the
  control plane for tokens, served from its cache.
- `teehr auth token` (personal tokens, for direct catalog use outside JupyterHub) returns a
  read-scoped token too.
- The legacy broker retires with the legacy API, as ADR-0018 planned.

## Consequences

- **Positive:** every commit to a registered table is recorded and attributed where it can be,
  whoever made it; inventories and tiles follow writes within minutes, in every project, without
  per-dataset pollers; the work a write leads to lives in one place. ADR-0004's rule (people write
  through the API) holds at Polaris, not by convention. Notebooks keep fast direct reads. The
  legacy broker can go.
- **Negative / cost:** a loop that reads every table's metadata every minute or two, as the
  control plane (it needs read-properties on every namespace); a token exchange per caller for API
  writes (cached); Keycloak client-scope bookkeeping on each project create and delete; the role
  composites change for existing projects (a one-off reconcile). Anyone who writes project tables
  from a notebook today has to switch to the SDK.
- **Tradeoff accepted:** a watched commit is known a minute or two after it lands, not at once,
  and a commit that skipped teehr-core's writer is recorded as `unattributed`. Producers stay
  trusted to write `public` directly (ADR-0019); the watcher records what they did but doesn't
  check it.

## Alternatives considered

- **Writers report their commits** (teehr-core's writer calls the API after committing). Exact
  and immediate for cooperative writers, but a hand fix, a raw Spark write or a crashed flow
  reports nothing, and every writer needs an API identity, which ADR-0019 avoided. The watcher sees
  all of them.
- **Polaris event listeners as the record.** No documented commit event in 1.8, best-effort
  delivery, and no read API. Possible later as a hint (above).
- **Every write through the API, producers included.** ADR-0019's first draft, rejected there for
  bulk writes.
- **Take write away from project roles in Polaris.** Simple, but the API writes as the caller,
  so it would stop writing too, unless it wrote as a service identity, which ADR-0004 rules out
  (Polaris should see who writes).
- **Leave direct writes allowed and only watch them.** The records would be complete, but writes
  would skip the API's schema rules, which is what ADR-0004 rejected.

## Notes

- **To verify on KinD before building 2:**
  - that a Keycloak token exchange by the control plane's client yields a token with that
    client's role scope;
  - that `fullScopeAllowed` off with a maintained client scope gives the web app's and
    JupyterHub's tokens exactly the read roles.
- **Before building 2,** check `public` and project tables on use1 for commits that didn't come
  from the API or a producer (snapshot summaries without `teehr.producer` and without an API
  write record): those are notebook writes that would stop working.
- **Order:**
  1. the watcher and its write records;
  2. inventory and tiles moved onto it, and the two pollers unscheduled;
  3. read-scoped user-facing clients and the control plane's write token;
  4. notebook sessions and the auth manager's new endpoint, with Phase 6's "Jupyter through the
     gateway".

  1 and 2 stand alone and fix the producer gap now.
- Amends ADR-0004 (how "writes through the API" is enforced) and ADR-0018 (notebook sessions, a
  new delegated-session kind).
