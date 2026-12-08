# Platform refactor roadmap (phase index)

- **Status:** Phases 0–5 built and on use1 (dark launch); 6 mostly done; 7 in progress; 8 and 9 not started. See [Status](#status).
- **Date:** 2026-11-11; status updated 2026-12-08
- **Issues:** [#133](https://github.com/RTIInternational/teehr-cloud-core/issues/133) (Phase 0), [#148](https://github.com/RTIInternational/teehr-cloud-core/issues/148) (the build; its checklist is kept current)

> **Canonical source:** the full, team-facing plan — with goals, gates, risks, and open
> decisions in detail — lives in the **[Phased Plan artifact](https://claude.ai/artifact/NDYWNmX5biKrBvPuZAdsNE)**.
> This file is a concise, version-controlled index so the ADRs' "Phase N" references resolve
> inside the repo. Where the two differ, the artifact is authoritative.

## Approach

Ten gated phases, each usable on its own and each unlocking the next. Breaking changes are
accepted (per the team's call in #133); the one hard constraint is **we do not lose the
existing warehouse data** — it is copied into the `public` project in the target data model
(Phase 7, #165), with the legacy `teehr` namespace kept serving until cutover.

## The phases

| Phase | Title | In one line |
| --- | --- | --- |
| **0** | Foundations and decisions | Ratify the ADRs; run the four de-risking spikes; draft the spec schema + canonical data model. *(This phase.)* |
| **1** | Project control plane | Project namespaces + prefix-scoped storage. |
| **2** | Identity propagation & write gateway | Data plane knows who is asking; API/SDK is the only write path; one schema owner. **Hard prerequisite for 3 and 5.** |
| **3** | User data upload & registration | Staged upload → inspect → load job (ADR-0014) + dataset registration. |
| **4** | Analytics spec & dual-path metrics | One dual-path metrics engine (vectorized-Python default, Spark for large) + the evaluation spec. |
| **5** | On-demand analytics as jobs | Submit → track → results; every run is a Kubernetes Job the control plane starts, under the caller's delegated identity (ADR-0014); per-project quotas. |
| **6** | Clients & Jupyter reconciliation | SDK / CLI / MCP; Jupyter goes through the gateway. |
| **7** | Migrate core, harden, cut over | Port data (not code) to the new model; run legacy alongside until parity; retire legacy. |
| **8** | Synchronous (inline) submission | Add in-request execution + size-based routing (inline vs job). Deferred until here by design. |
| **9** | Lighten & split `teehr` | Publish a dependency-light core (metric kernels + data model, Spark optional); heavy pieces move to the platform. |

## Status

As of 2026-12-08; [#148](https://github.com/RTIInternational/teehr-cloud-core/issues/148) has the detail.

| Phase | Status |
| --- | --- |
| **0** | Done (ADRs ratified 2026-11-13). |
| **1–3** | Done; on use1 since 2026-11-16, project creation limited to admins (#171). |
| **4–5** | Built and in daily use on use1 (platform evaluations run on a schedule); no formal gate run. |
| **6** | SDK, CLI, MCP (ADR-0024 phase 1), the projects web UI and project dashboards done. Jupyter decided by ADR-0027: people reach data only through the API. Left: notebooks signed in by JupyterHub (a session token); a Polaris principal per project role, then people's realm roles and the principal sync removed; MCP hosting. |
| **7** | Legacy data in `public`; v1 ingests (USGS, NWM streamflow, NWPS, NRDS), derived tables and maintenance on schedules; producers report their writes, and a drain job per project keeps series inventories and layer tiles current after every write (ADR-0027 steps 1–2); the control plane on 2 pods; the forecast, retrospective, NWMD and data dashboards on the v1 API. Left before cutover: gridded/forcing data in v1; retiring legacy flows, the legacy API and the `teehr` namespace; #167 and #206 before opening projects to users; ratifying ADRs 0015 and 0021–0027. |
| **8** | Not started. |
| **9** | `teehr-core` exists and adopters pin it by commit; publishing waits for cutover. |

## Sequencing

- **Critical path:** 0 → 1 → 2 → 5 → 6 → 7.
- **Hard prerequisites:** Phase 0 and Phase 2 (the backbone — 3 and 5 should not ship until 2 holds).
- **Parallelism:** after Phase 0, the tenancy track (1 → 2 → 3) and the analytics track (4) run
  largely independently and converge at Phase 5; Phase 4 can start as soon as Phase 0 fixes the spec
  schema (it touches `teehr`, not the control plane).
- **Effort shape:** a multi-quarter program. Phase 0 short but gating; 1, 2, 5 are the heavy lifts;
  3, 4, 6 moderate; 7 is migration/cleanup. No calendar dates — sprint sizing is the team's step
  once the open decisions are settled.

## Cross-cutting (run through every phase)

- **Schema migrations, automated** — versioned, applied via CI/CD or a job, never at app startup or
  by hand from a notebook (control-plane DB → Alembic; Iceberg per-namespace migration or the
  Phase 0 decision to not migrate — see ADR-0006).
- **Backward compatibility** — breaking changes accepted, data loss not; legacy retired in Phase 7.

## Phase ↔ ADR map

The ADRs ([`adr/`](adr/)) are the Phase 0 deliverable; each lands in a later phase:

| Phase | ADRs it realizes |
| --- | --- |
| 0 | All ADRs ratified; spikes run |
| 2 | ADR-0004 (write gateway / API access path) |
| 3 | ADR-0014 (API-started jobs) |
| 4 | ADR-0002 (metric engine), ADR-0011 + ADR-0012 + ADR-0010 (spec & data model), `spec-schema-v0.md`, `warehouse-data-model.md` |
| 5 | ADR-0003 (analytics submission), ADR-0014 (API-started jobs) |
| 7 | ADR-0006 (migrations), ADR-0009 (branching & cutover) |
| 8 | ADR-0002 / ADR-0003 (inline submission + routing) |
| 9 | ADR-0007 (package decomposition), ADR-0002 (light-core kernels) |

Cross-cutting: ADR-0001 (warehouse layout), ADR-0005 (units), ADR-0013 (evaluation-system boundary).
