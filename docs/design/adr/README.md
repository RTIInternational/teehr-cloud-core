# Architecture Decision Records

This directory holds the Architecture Decision Records (ADRs) for the project-based
platform refactor tracked in [#133](https://github.com/RTIInternational/teehr-cloud-core/issues/133).

Each ADR captures one decision: its context, the call, and the consequences. They are the
**Phase 0 deliverable** of the [phased plan](https://claude.ai/artifact/NDYWNmX5biKrBvPuZAdsNE) —
the phase gate is "ADRs ratified by the team; all four spikes pass or have a documented fallback."
See [`../roadmap.md`](../roadmap.md) for the phase index (which ADR lands in which phase).

ADRs are cross-cutting architecture and live in `teehr-cloud-core` because it is the shared
core across deployments (`teehr-hub`, `teehr-fved`). An accepted ADR is not re-litigated; a
superseded one is marked `Superseded by ADR-NNNN` rather than edited away.

## Status values

- **Proposed** — written, awaiting team ratification.
- **Accepted** — ratified; build to it.
- **Deferred** — a deliberate decision to not decide yet, with the trigger that reopens it.
- **Superseded** — replaced by a later ADR.

## The decisions

| ADR | Title | Status |
| --- | --- | --- |
| [0001](0001-warehouse-layout.md) | Warehouse layout: project = namespace, table-per-dataset | Accepted (team call, 2026-11) |
| [0002](0002-metric-engine.md) | Metric engine: one definition, two backends | Accepted (2026-11-13) |
| [0003](0003-analytics-submission.md) | Analytics submission: Prefect job runner, inline deferred | Accepted (per #133) |
| [0004](0004-api-as-access-path.md) | API as the access path (writes now, reads later) | Accepted (2026-11-13) |
| [0005](0005-unit-handling.md) | Unit handling: canonical-on-ingest, metric-aware display | Accepted |
| [0006](0006-warehouse-migrations.md) | Warehouse migration strategy | Deferred |
| [0007](0007-package-decomposition.md) | Decompose `teehr` by function, package by dependency weight | Accepted (2026-11-13) |
| [0008](0008-repo-topology.md) | Repo & packaging topology | Accepted (2026-11-13) |
| [0009](0009-branching-and-deployment.md) | Branching & deployment strategy during the refactor | Accepted |
| [0010](0010-series-identity.md) | Series identity — `series_key`, locations as a linked layer | Accepted (2026-11-13) |
| [0011](0011-interface-parity-verirace.md) | Interface parity with VeriRace; deviate on substrate | Accepted (2026-11-13) |
| [0012](0012-temporal-extent.md) | Temporal extent — fixed periods & a general window model | Accepted (2026-11-13) |
| [0013](0013-evaluation-system-boundary.md) | Evaluation-system boundary & deployment ancillary services | Accepted (2026-11-13) |
| [0014](0014-api-jobs-as-kubernetes-jobs.md) | Work the API starts runs as Kubernetes Jobs, not Prefect | Accepted (2026-11-15) |
| [0015](0015-decompose-teehr-by-extraction.md) | Decompose `teehr` by extraction; legacy `teehr` frozen until cutover | Proposed (2026-11-17) |
| [0016](0016-jobs-write-in-process.md) | Jobs write their data in-process; the control plane keeps the record (amends 0004) | Accepted (2026-11-18) |
| [0017](0017-runs-across-pods.md) | A run's shards run across pods, from a queue the control plane keeps (amends 0014) | Accepted (2026-11-18) |
| [0018](0018-credentials.md) | Credentials: delegated sessions in the control plane; personal tokens and a CLI login | Accepted |
| [0019](0019-derived-datasets-and-v1-flows.md) | Platform producers write the warehouse directly with a shared writer; runs find changes in Iceberg metadata | Accepted |
| [0020](0020-service-accounts-as-members.md) | Project membership is the one source of access; service accounts are members | Accepted (2026-11-23) |
| [0021](0021-gridded-data-products.md) | Gridded data products live in teehr-icechunk, outside the evaluation system | Proposed (2026-11-22; amended 2026-12-15) |
| [0022](0022-public-read.md) | Public read of system projects, per deployment, through a read-only service account | Proposed (2026-11-30) |
| [0023](0023-series-inventory.md) | A series inventory per timeseries dataset, derived from the table by its changes | Proposed (2026-12-02) |
| [0024](0024-mcp-server.md) | An MCP server for agents, in the SDK, run locally first and hosted later | Proposed (2026-12-06) |
| [0026](0026-layer-vector-tiles.md) | Vector tiles (PMTiles) for layers, built by a job, served through the API | Proposed (2026-12-07) |
| [0027](0027-people-through-the-api.md) | People reach data only through the API; producers report their writes | Proposed (2026-12-07) |
| [0028](0028-control-plane-modules.md) | The control plane is a platform and modules that register what they add | Proposed (2026-12-21) |
| [0025](0025-dashboards-read-shared-evaluations.md) | Dashboards can read the shared evaluations of system projects | Proposed (2026-12-07) |

## Phase 0 exit checklist

**ADRs ratified** ✓ — ratified by the team **2026-11-13**; every ADR above is Accepted (0006
remains Deferred by design), with the shared understanding that details will surface during
implementation and are handled by superseding ADRs, not by re-litigating accepted ones.

**Four spikes pass or have a documented fallback:**

1. End-user identity propagation to Trino/Spark against Polaris *(riskiest; fallback: route
   per-user reads through the job plane)*.
2. Prefix-scoped `allowed_locations` + STS vending proving S3-level isolation.
3. Analytics spec compiles and runs with vectorized-Python / Spark **parity** on a real spec.
4. Cost/weight estimator calibrated against a month of real metric runs.

**Two design artifacts drafted:**

- Analytics spec schema v0 (`../spec-schema-v0.md`).
- Target canonical warehouse data model (`../warehouse-data-model.md`) — normalized
  domains; separate variable / interval / statistic fields; canonical units.

See [`template.md`](template.md) for the ADR format.
