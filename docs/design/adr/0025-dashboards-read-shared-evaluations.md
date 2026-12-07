# ADR-0025: Dashboards can read the shared evaluations of system projects

- **Status:** Proposed
- **Date:** 2026-12-07
- **Deciders:** TEEHR team
- **Related:** ADR-0011 (interface parity with VeriRace), ADR-0020 (membership is the one source
  of access), ADR-0022 (public read of system projects), ADR-0024 (MCP server; the agent trials
  that found this)

## Context

A dashboard's panels read an evaluation's results, and today that evaluation must be saved in the
dashboard's own project: saving refuses `evaluation 'x' isn't saved in project 'y'`, and the
latest-run lookup searches only that project. A hydrograph's `values` source can already name
`public.<dataset>`; evaluation sources can't name anything outside the project.

`platform` holds the shared evaluations behind the official dashboards: every public forecast and
simulation against USGS observations, by gage and lead time, kept current by scheduled runs.
Everyone can read them (ADR-0020's default group; ADR-0022 for anonymous readers). But a user who
wants their own view of them, say a dashboard of a few gages, or a shared evaluation beside one
of their own, has to copy the spec into their project and run it there in full. In the second
agent trial that was a 3.5-minute run reading 4.3 GB to reproduce numbers `platform` already had,
and the copy then needs its own runs to stay current.

The fork: keep dashboards project-local and make copying easier, or let a dashboard read
evaluations in other projects, and if so which.

## Decision

We will let a dashboard read evaluations in **system projects** (`public`, `platform`), named
like datasets: `evaluation: platform.fcst_nwm31_short_range`. Evaluations in other tenant
projects stay out of reach.

1. **Spec.** An evaluation reference (a panel's `source.evaluation`, a variable's
   `from.evaluation`) is a bare slug (the dashboard's project) or `<system project>.<slug>`.
   Slugs can't contain a dot, so the form is unambiguous, and it matches dataset references. A
   pinned `run` must be a run of the evaluation it names, in that project.
2. **Saving and checking.** `check_references` and `resolve_runs` look the evaluation up in the
   project the reference names. A reference to a tenant project other than the dashboard's own is
   refused (`only evaluations in system projects can be read from another project`).
3. **Reading.** `sources` in the dashboard's response say each evaluation's project beside its
   run, and the web app reads results with that project (`fetchResults(project, runId)` already
   takes one). Every read goes out as the viewer, so the API's usual read check applies: anyone
   who can see a system project can see its evaluations.
4. **Deleting a shared evaluation.** Deleting an evaluation in a system project that other
   projects' dashboards read is refused with a 409 that counts them (names only of dashboards the
   caller can see), unless `force`. Those panels then show the "no succeeded run" state, as a
   project-local dashboard's do when its evaluation is deleted with `force`.
5. **The MCP server and docs.** Once built, the instructions and the `build_dashboard` prompt
   point agents at `platform.<slug>` instead of copying; the dashboards guide documents the form.

## Consequences

- **Positive:** users and agents build dashboards over the platform's evaluations without
  recomputing them, and their panels stay current with the platform's scheduled runs. A dashboard
  can show a shared evaluation beside a user's own, e.g. their model beside the NWM. No new access
  path: everyone who can read `platform` already can read these results.
- **Negative / cost:** a platform evaluation now has readers outside its project. Changing its
  spec (dropping a metric, a grouping or a rollup level) can empty panels in dashboards its
  maintainers can't see; deleting it needs `force`. The web app and the dashboard code learn a
  project per source. One more case in `check_references`, `resolve_runs` and the deletion check.
- **Tradeoff accepted:** tenant-to-tenant references are left out. They'd break for every viewer
  who isn't a member of both projects, and a dashboard's panels must work for everyone who can
  open it. A project that wants another tenant's evaluation copies it, as today.

## Alternatives considered

- **Keep dashboards project-local; add a copy-evaluation action.** No coupling, but every view of
  shared data is a full recompute plus a copy that drifts and needs its own runs. That's what the
  agent trial ran into.
- **Any project the viewer can read.** More general, but a dashboard in project A reading project
  B works only for viewers in both, so the same dashboard would break for some of its viewers.
  System projects are readable by everyone, which is what makes them safe to reference.
- **A `project:` field on the source** instead of a qualified name. Equivalent, but `public.<name>`
  already qualifies datasets, and the agent in the trial reached for `platform.<slug>` unprompted.
- **Dashboards in system projects only** (users ask admins). Keeps everything local, but users
  can't make their own views, and system projects fill with personal dashboards.

## Notes

- Parity (ADR-0011): the dashboard spec is shared with VeriRace, so a qualified evaluation name
  is new to both. Raise it in teehr-shared-eval-spec's decisions before building, so VeriRace
  either adopts it or knowingly doesn't (a TEEHR dashboard using it then won't load there).
- Open: whether variables' `from` lists drawn from a shared evaluation's results (every gage in
  the platform's results) need a cap in the UI; the platform's largest evaluations have about
  8,600 gages.
- The `values` source already reads `public.<dataset>`; nothing changes there.
