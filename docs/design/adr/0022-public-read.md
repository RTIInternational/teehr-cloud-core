# ADR-0022: Public read of system projects, per deployment, through a read-only service account

- **Status:** Proposed
- **Date:** 2026-11-30
- **Deciders:** TEEHR team
- **Related:** ADR-0001 (system projects), ADR-0004 (the API as the access path), ADR-0018
  (credentials), ADR-0020 (service accounts are members), teehr-hub dashboards on v1

## Context

Every read needs a signed-in caller today:

- **The legacy API** answers 401 to anything unauthenticated, except health and docs. Its
  anonymous row cap and rate limit (200 rows, 20 requests a minute) never apply.
- **The dashboards** wrap every route in `RequireAuth`. No deployment sets the `VITE_API_KEY`
  fallback.
- **The control plane** authenticates every request with a Keycloak token or a personal token
  (ADR-0018). Every signed-in user may read a system project (`public`, `platform`).
- **Reads act as the caller.** The control plane reads Iceberg tables through Polaris with the
  caller's own token, so Polaris enforces their roles (ADR-0004). An anonymous caller has no
  token to read with.

teehr-fved's dashboards must be open to the public without a login. teehr-hub may want the same
for its evaluation dashboards. Other deployments, or a deployment's system projects holding data
it can't share, need login as now.

The fork: keep reads signed-in only, or let a deployment open its system projects' reads to
anyone.

## Decision

**A deployment may turn on public read (`controlPlane.publicRead`, off by default). Then
requests without credentials may read its system projects through a fixed set of read-only
operations. The control plane serves those reads as a read-only service account, under
anonymous rate and size limits.**

- **What's public.** Only system projects (`ProjectKind.SYSTEM`), and only these operations:
  - projects: list (system projects only), get
  - datasets: list, get, read data, distinct
  - evaluations: list, get, get a version
  - runs: list, get, read results, results distinct
  - `/v1/domains` (units, periods, metrics, variables)

  Everything else needs a login as now: writes, uploads, run starts and plans, tokens, `/me`,
  run logs, dataset write history, and tenant projects. An anonymous request for one of those,
  or for a tenant project, gets 401 (not 404), so a client knows to sign in.
- **Reads act as a service account: `teehr-public-reader`.** It's a Keycloak client with client
  credentials, as ADR-0020's service accounts are. It holds only the system projects' read
  catalog role (`SYSTEM_PROJECT_READER_ROLES`, today `teehr-read-only`). The control plane gets
  its token by client credentials, caches it as it caches delegated sessions, and reads with it.
  So Polaris still enforces what an anonymous read may touch, and a bug in the operation list
  can't reach a tenant project. It's never the control plane's own client, which provisions
  Polaris and Keycloak. Its credentials are a deployment secret
  (`PUBLIC_READER_CLIENT_ID` / `_SECRET`), and public read stays off without them.
- **The anonymous caller.** An identity with subject `anonymous`, no roles and the service
  account's token. Logs and audit lines name it `anonymous`. It is never a project member.
- **Limits, for anonymous callers only:**
  - a rate limit per client address (`PUBLIC_READ_RATE_RPM`), answered with 429 and
    `Retry-After`
  - smaller page caps (`PUBLIC_READ_MAX_ROWS_JSON` / `_BINARY`)
  - `distinct` capped as now

  Signed-in callers keep today's limits. The control plane runs one replica, so the rate
  limiter is in-process. A second replica needs a shared one.
- **Signed-in callers are unchanged.** A request with credentials is authenticated as now, and
  bad credentials still get 401, never a quiet fall back to anonymous. A signed-in user reads
  system projects with their own token, and their own projects too.
- **The frontend.** `VITE_PUBLIC_DASHBOARDS` makes the dashboard routes open: with no session,
  requests go without a token. The login button stays, for project and evaluation pages and
  admin, which keep `RequireAuth`.
- **Configuration.** `var.controlPlane.publicRead` (`CONTROL_PLANE_PUBLIC_READ`), the reader's
  secret, and the limits, per deployment. The service account and its role come from the realm
  bootstrap (keycloak-bootstrap) when a deployment turns public read on.

## Consequences

- **Positive:**
  - fved can publish dashboards without accounts.
  - Public and signed-in reads share one code path and one API.
  - Polaris, not just the operation list, bounds what anonymous reads can see.
  - It's off unless a deployment turns it on.
- **Negative / cost:**
  - The control plane takes public traffic, and its reads run in-process (PyIceberg and
    DuckDB). Heavy public reading competes with job coordination (shard queues, grants) on its
    single replica. The limits are the guard. If they bind, split reads onto their own replicas
    (a read-only deployment of the same image) and revisit this ADR.
  - A new secret, a realm client, rate limiting and anonymous caps to keep.
- **Tradeoff accepted:**
  - Everything in a deployment's system projects becomes public when it turns this on; there is
    no per-dataset choice. A dataset that can't be public belongs in a tenant project.
  - Per-address rate limits are easy to spread across addresses. They protect against accidents
    and casual scraping, not a determined attacker; the ingress (or a CDN) would take that.

## Alternatives considered

- **Signed-in only (today).** Fails fved's need.
- **A shared guest login or API key in the frontend bundle** (what `VITE_API_KEY` allowed). A
  secret shipped to every browser isn't a secret. It's also a user with whatever that account's
  roles become, and invisible as anonymous in logs.
- **Anonymous access in Polaris itself.** Polaris has no anonymous principal. It would also open
  direct catalog reads (Spark, PyIceberg, DuckDB), which bypass the API's limits.
- **Static exports for the public** (results pre-rendered to JSON, GeoParquet or PMTiles on
  S3/CloudFront when a run finishes). It scales without touching the control plane, but it's a
  second publishing path to keep in step with runs, and only covers what's exported. Worth
  revisiting for high-traffic pages, alongside HTTP caching.
- **Always public, no flag.** Deployments differ: some system projects may hold data that can't
  be shared.

## Notes

- **Caching.** A run's results and a snapshot's `distinct` never change, and anonymous responses
  are the same for everyone. So `Cache-Control` and an `ETag` from the snapshot id would let a CDN
  absorb repeat public reads. Follow-on work, not part of this decision.
- **Gridded products** (teehr-icechunk, xpublish, ADR-0021) authorize on their own. If fved
  needs public gridded dashboards, the same idea (a flag, a read-only identity, limits) applies
  there separately.
- **Open:**
  - Should `list_projects` show anonymous callers system projects only, or nothing? The proposal
    is system projects only, since the dashboards need the names.
  - What limits to start fved with? v0's anonymous numbers (200 rows, 20 requests a minute) are
    too low for a map of about 8,500 gages. Start from the dashboards' real request pattern.
