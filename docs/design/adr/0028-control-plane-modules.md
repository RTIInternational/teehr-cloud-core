# ADR-0028: The control plane is a platform and modules that register what they add

- **Status:** Proposed
- **Date:** 2026-12-21
- **Deciders:** TEEHR team
- **Related:** teehr-hub #707 (gridded v1), #363 (one runs table, one `/runs`), ADR-0013 (evaluation-system
  boundary), ADR-0014 / ADR-0016 / ADR-0017 (jobs, their writes, fan-out), ADR-0021 (gridded data products),
  ADR-0026 (layer tiles)

## Context

The control plane grew one kind of work at a time: uploads, evaluation runs, tiles, the drain, and now gridded weights
and mean areal runs. Each added a branch wherever jobs are handled: the job grant (`task`, `finish`, the datasets a job
writes, which kinds fan out), `kube` (image and environment), the pod's entry, and the runs routes. Shared code sat in
one kind's files (the shard queue in `jobs/run.py`) or behind private names other modules imported anyway.

So adding a kind meant editing the platform, and a deployment that wants only some of the work (FVED without
evaluations, a hub without gridded) can't leave the rest out. The fork: split into separate services, or keep one
service and draw the boundaries inside it.

## Decision

We keep **one service, one API and one Postgres database**, split into a **platform** and **modules**:

- **Platform:** auth, projects and membership, credentials, jobs (start, limits, reconcile, logs, shards, the job
  grant), `/runs` (list, get, logs, cancel, `POST /runs`) and the warehouse (datasets, domains and units, tables,
  writes, the drain, series inventories, **layers and their tiles**).
- **Modules:** **evaluation** (evaluations, their runs' plans, results, tables and work files, **dashboards** and
  their values), **gridded** (weights and mean areal runs), **uploads** (loading users' files).

A module declares what it adds in a `Module` (`src/registry.py`): its routers, its **job kinds** and its **run kinds**.

- A **job kind** gives its record's hooks (find the row a job was started for, what its task adds, started,
  progress, finished, the datasets it may write), whether it fans out or builds tiles, its image and environment, and
  its pod's entry and shard worker as `module:function` paths, imported only when the job runs (the main image never
  loads gridded code).
- A **run kind** is a kind of `runs` row: how it shows, whether `GET /runs` lists it by default, and, if it starts at
  `POST /runs`, its body and how it starts. `POST /runs`' body is the union of the registered kinds' bodies.

`src/modules.py` names the platform and the modules; `main.py` registers them, serves their routes, and the pod
registers them before it runs a job. The platform reads the registry and never names a module; modules import the
platform and never each other. `main.py`, `modules.py` and `models.py` (one metadata for one migration chain) are the
exceptions. CI checks these rules (import-linter).

**Columns on `runs`.** Runs of every kind share one table (#363). A module adds a column to `runs` only for a foreign
key or an indexed filter; anything else goes in `task`. `evaluation_version_id` is the one such column today: null
unless `kind` is `evaluation`.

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

- The module switch (`CONTROL_PLANE_MODULES`) says which modules a deployment registers; the platform always does.
