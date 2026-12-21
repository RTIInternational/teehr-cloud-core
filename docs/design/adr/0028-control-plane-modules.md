# ADR-0028: The control plane is a platform and modules that register what they add

- **Status:** Proposed
- **Date:** 2026-12-21
- **Deciders:** TEEHR team
- **Related:** teehr-hub #707 (gridded v1), #363 (one runs table, one `/runs`, this split), ADR-0013 (evaluation-system
  boundary), ADR-0014 / ADR-0016 / ADR-0017 (jobs, their writes, fan-out), ADR-0021 (gridded data products),
  ADR-0026 (layer tiles), ADR-0027 (write reports and the drain)

## Context

The control plane grew one kind of work at a time: uploads, evaluation runs, tiles, the drain, and now gridded weights
and mean areal runs. Each added a branch wherever jobs are handled: the job grant (`task`, `finish`, the datasets a job
writes, which kinds fan out), `kube` (image and environment), the pod's entry, and the runs routes. Shared code sat in
one kind's files (the shard queue and `open_warehouse` in evaluation's `jobs/run.py`) or behind private names other
modules imported anyway (`_layer`, `_weights`). The warehouse's value reading imported the dashboard spec, and
deleting a layer called the uploads code that built its tiles.

So adding a kind meant editing the platform, and a deployment that wants only some of the work (FVED without
evaluations, a hub without gridded) can't leave the rest out. The fork: split into separate services, or keep one
service and draw the boundaries inside it.

## Decision

We keep **one service, one API and one Postgres database**, split into a **platform** and **modules**. The platform
never names a module; modules import the platform and never each other.

### What each part owns

| Part | Owns | Main files (`control-plane/src/`) |
|---|---|---|
| Platform: core | Auth, projects and members, credentials and sessions, provisioning, jobs (start, limits, reconcile, logs, cancel), the shard queue (ADR-0017), the job grant API, `/runs` for every kind, staging, the registry | `auth`, `access`, `sessions`, `provisioning`, `routes/projects`, `kube`, `jobs/__init__`, `shards`, `routes/job_grants`, `routes/jobs`, `routes/runs`, `registry`, `modules`; pod side `jobs/__main__`, `jobs/grant`, `jobs/shard_queue`, `jobs/logship` |
| Platform: warehouse | Datasets by type, domains and units, tables, reads and writes, write reports and the drain (ADR-0027), series inventories, **layers and their tiles** (ADR-0026) | `routes/datasets`, `routes/domains`, `routes/tiles`, `tiles`, `tables`, `drain`, `places`, `expressions`; pod side `jobs/reads`, `jobs/writes`, `jobs/tiles`, `jobs/drain` |
| Evaluation | Evaluations, their runs' plans, results, tables and work files, **dashboards and their values** | `evaluations`, `incremental`, `dashboards`, `dashboard_spec`, `values`, `routes/evaluations`, `routes/evaluation_runs`, `routes/dashboards`, `jobs/run` |
| Gridded | The repo registry (repos and the writes ingests report), weights and mean areal runs, reading Icechunk repos | `routes/repos`, `routes/gridded_runs`, `jobs/weights`, `jobs/mean_areal`, `jobs/repos` |
| Uploads | Loading users' files | `uploads`, `geofiles`, `routes/uploads`, `jobs/load` |

The full list is the import contracts in `control-plane/pyproject.toml` (`[tool.importlinter]`); a test fails if a
file under `src/` is in none of them, or in more than one. `models.py` (one SQLAlchemy metadata for one migration chain)
and `main.py` (the composition root) belong to no part.

Dashboards are evaluation's because they show evaluation results. Tiles are the warehouse's because they belong to
layers, whichever module wrote the layer: a load builds them, a tiles job rebuilds them, deleting a layer deletes them.

### The registry

A module declares what it adds in a `Module` (`src/registry.py`): its routers, its **job kinds** and its **run kinds**.

- A **job kind** is a kind of `jobs` row. It gives its record's hooks (find the row a job was started for, what its
  task adds, started, progress, finished, the datasets it may report writes to), whether it fans out or builds tiles,
  its image and environment (gridded jobs: the gridded image), and its pod's entry and shard worker as
  `module:function` paths, imported only when the job runs, so the main image never loads gridded code.
- A **run kind** is a kind of `runs` row: how it shows, whether `GET /runs` lists it by default, and, if it starts at
  `POST /runs`, its body and how it starts. `POST /runs`' body is the union of the registered kinds' bodies, told
  apart by `kind`.

Every run kind has a job kind of the same name, from the same module (`evaluation`, `weights`, `mean_areal`):
registering a run kind without one fails. Job kinds with no run kind (`upload`, `tiles`, `drain`) keep their own
records (`uploads`, `layer_tiles`) or none. Evaluation's job kind was `run` until migration 0030.

`src/modules.py` lists the platform's own kinds (tiles, drain) and each module by `module:attribute` path, so a module
that's off is never imported. `main.py` registers them, adds `POST /runs` and serves their routers; a job's pod
registers every module before it runs (it only runs jobs the app started).

### Runs

Runs of every kind are rows of one `runs` table with a `kind` and a `task` (the kind's own details, JSON). One `/runs`
API serves them: list (`?kind=`, repeatable; by default evaluation runs), get, logs, cancel, and `POST /runs` for the
kinds that start there. Evaluation runs start at `POST /evaluations/{slug}/runs`.

A module adds a column to `runs` only for a foreign key or an indexed filter; anything else goes in `task`.
`evaluation_version_id` is the one such column today: null unless `kind` is `evaluation`.

### The module switch

`CONTROL_PLANE_MODULES` (Garden: `var.controlPlane.modules`) lists the modules a deployment serves, comma-separated;
empty serves every module, and the platform is always on. A module that's off has no routes, its run kinds aren't in
`GET /runs` or `POST /runs`, and the job grant doesn't know its job kinds. An unknown name stops the app at startup.

### Checks

CI (`.github/workflows/control-plane-ci.yml`) runs the import contracts (`lint-imports`), ruff, the tests with the
gridded extra (including the API contract snapshot) and a check that the main image, without that extra, starts the
app and a pod's entry.

Folders per module wait until a module moves out or the files get hard to follow; the boundaries hold without them.

## Consequences

- **Positive:** a new kind of work is a module, with no platform edits. A deployment can turn modules off. The
  boundaries are checked, not just agreed, so a later split into services starts from clean seams.
- **Negative / cost:** an indirection (a hook or a registered kind instead of an `if`). One shared `models.py` and
  migration chain still ties every module to the platform's release.
- **Tradeoff accepted:** modules share the platform's database and process, so a module's bug or load affects the
  others; we take that for one deployment and one schema to run.

## Alternatives considered

- **Separate services per module** (own API, own database): clean ownership, but every run, grant and dataset
  crossing becomes a network call and a second auth path, for a team that deploys them together anyway.
- **A table per kind of run** (`gridded_runs` beside `runs`): runs share their lifecycle, columns and routes, so this
  doubled the routes and queries for little gain (#363 went to one table).
- **Leave the branches:** cheapest now, but each new kind touches every branch, and nothing keeps modules apart.

## Notes

**Adding a module:** write its routes and job code in their own files; define a `Module` (routers, job kinds, run
kinds) in its main route file; add it to `MODULES` in `src/modules.py`; add its files to the import contracts in
`pyproject.toml`; add a table and migration if it needs one (in `models.py`). If its jobs need another image, its job
kinds say so (`image`, `env`), as gridded's do.

**Known exceptions:**

- The drain's pod entry takes a log-flush callback, so `jobs/__main__.py` calls it by name rather than through the
  registry.
- `main.py` adds the evaluation spec and dashboard schemas to the OpenAPI document only when evaluation is on.
