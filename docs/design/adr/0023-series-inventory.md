# ADR-0023: A series inventory per timeseries dataset, derived from the table by its changes

- **Status:** Proposed
- **Date:** 2026-12-02
- **Deciders:** TEEHR team
- **Related:** ADR-0001 (table per dataset), ADR-0010 (series tables), ADR-0019 (derived datasets,
  change detection, the shared writer), #315 (dataset coverage), teehr-hub #653 (data
  availability dashboard)

## Context

The data availability dashboard answers "what does the platform hold?" in two ways:

- **Per dataset** (the Datasets tab): rows, time span and rows per month. #315 gives this from
  table metadata, at no cost.
- **Per location** (the Locations tab): for a gage, every dataset with data there, and when. The
  legacy dashboard precomputed `configurations_by_location` by scanning both timeseries tables.

Metadata can't answer the per-location question, and neither can the series tables:

- A series table lists the series of every dataset that shares it. The NWM 3.1 configurations
  share `nwm31_short_range_series`, so it can't say that a CONUS reach has no Alaska data.
- It holds no times: not when a series starts or ends, or how complete it is.

Scanning each timeseries table per question costs a full read of the largest tables. So the
answer has to be precomputed. The fork: maintain it **in the write path** (each write updates
it), or **derive it from the tables** (a build reads what changed).

Writes happen in many places: ingest flows and the API's load jobs (both through
`teehr_core.warehouse`), `replace_months` reloads that delete rows, filtered overwrites, notebook
fixes and Spark maintenance. ADR-0019 met the same problem for incremental runs and chose the
tables' own metadata over write records, because every writer leaves a trace there and not every
writer can be made to keep a record.

## Decision

We will keep a **series inventory** for each timeseries dataset: a derived dataset built from its
source table, refreshed incrementally from the source's changes (ADR-0019's change detection), by
a scheduled flow.

### What it holds

One table per timeseries dataset, `<dataset>_inventory`, of a new derived kind `inventory`, with
a row per series and month and a row per series overall:

| Column | Type | Meaning |
| --- | --- | --- |
| `series_key` | string | the source's series |
| `month` | date, nullable | the month's first day (UTC) of the source's partition column (`reference_time` for forecasts, else `value_time`); **null for the series' overall row** |
| `rows` | int64 | rows in that month (overall: in all) |
| `first_value_time`, `last_value_time` | timestamptz | |
| `first_reference_time`, `last_reference_time` | timestamptz, nullable | forecasts only |
| `members` | int32, nullable | distinct `member` values, where the dataset has them |

- Key (`series_key`, `month`); unpartitioned; sorted by `series_key`, so reading one series, or a
  few, touches little.
- **Size:** rows ≈ series × months with data, plus one per series. A gage dataset over 17 years
  is ~8.4k × 204 ≈ 1.7M rows; an operational NWM configuration ~8k × 24 ≈ 0.2M; the 1979–2023
  retrospective ~8k × 540 ≈ 4.3M. Each is tens of MB at most, against the source's GBs to TBs.
- The overall rows are the series-level summary (where a series starts and ends, its rows): a
  dashboard loads them all up front, a few hundred thousand across `public`. The month rows give
  one series' coverage on demand: a gage's months in every dataset (a per-gage coverage heatmap).

### How it's built

`teehr_core.warehouse.inventory.refresh(source, target)`, next to the other derived builders:

1. Read the source state the last refresh recorded (a `teehr.source-state` property on the
   inventory's table) and ask `changes(source, since_state)` for the months that changed since.
   No state, or changes that can't be told (delete files, files without bounds), means every
   month.
2. For each changed month, scan that partition of the source: only `series_key`, the time
   columns and `member`, through the partition filter. Group by series into month rows.
3. Keep the other months' rows as they are, and recompute every series' overall row from its
   month rows.
4. Replace the inventory in **one commit** (it's tens of MB at most, so rewriting it whole is
   simpler than deleting rows), recording the source's new state and snapshot (the lineage
   properties `build_derived` records). A failed refresh leaves the inventory as it was, and the
   next one picks up the same months.

A month that lost all its rows loses its inventory rows; a series with no rows left loses its
overall row. Sorting and compaction make their months look changed (ADR-0019), which costs a
rescan of months that already hold the right answer, never a wrong one.

- **Cost:** the first build reads each source once, a few columns of it. After that, a refresh
  after an ingest reads the month the ingest wrote, usually the current one.
- **Who runs it:** a platform flow in each deployment (`v1-refresh-series-inventory` in
  teehr-hub), every few hours, over every timeseries dataset in `public`, one at a time.
  Datasets that didn't change cost a metadata read. The flow writes as the platform automation
  account, as ingests do (ADR-0020).

### How it's registered

The control plane creates `<dataset>_inventory` with each timeseries dataset in a **system
project** (whose platform flows refresh it), as it creates the series table; the timeseries'
metadata names it (`timeseries.inventory`). A tenant project's timeseries gets none: an empty
inventory nothing refreshes would read as "no data". Existing datasets get theirs from
`PUT …/datasets/{dataset}/inventory`, which creates it if it's missing (and does nothing
otherwise); the flow calls it for each timeseries before refreshing. An inventory is deleted with
its timeseries, and can't be deleted on its own.

### How it's read

Through the existing dataset reads: no new endpoint is needed at first.

- **Series summary:** `GET …/datasets/{dataset}_inventory/data?filter=month IS NULL`, Arrow.
- **One series' months:** `…/data?filter=series_key = 'x' AND month IS NOT NULL`.
- **Location → datasets** for the Locations tab is a join the dashboard makes from what it loads
  up front:
  - datasets whose series are keyed by location (`location_layer` set, e.g. USGS, Penn State):
    their series table's `location_key`;
  - others through the crosswalks to them (`usgs_nwm31`, `usgs_nrds22`, the RFC gauges), then
    each dataset's inventory: only the datasets with data at that series are listed, which is
    what a shared series table can't say.

A server-side lookup (`GET …/locations/{layer}/{key}/datasets`) can come later, for the CLI and
the dataset explorer, from the same tables.

## Consequences

- **Positive:**
  - Per-location answers are exact, including for the NWM configurations' shared series table,
    and come with time spans and monthly coverage.
  - Every writer is covered, including ones that will never call the writer: the inventory
    follows the table, not the writes.
  - It's an ordinary dataset: readable through the API, with lineage, deleted with its source.
  - Shared across deployments: the builder is in teehr-core, the registration in the control
    plane; a deployment only schedules the flow.
- **Negative / cost:**
  - One more table per timeseries dataset, and a flow to keep running.
  - The inventory lags the data by up to the refresh interval.
  - The first build reads every source once; the largest (NWM medium range, the retrospective)
    take a while.
- **Tradeoff accepted:** freshness for robustness. A write-path inventory would be current at
  once, but only for the writers that maintain it.

## Alternatives considered

- **Maintain it in the writer.** `write_timeseries` knows each batch's series and times, so it
  could merge them in the same commit. But deletes (`replace_months`, filtered overwrites) need
  the inventory recomputed, not merged, and writers outside `write_timeseries` (Spark, hand
  fixes) would leave it wrong with no way to tell. It also adds a second table to every ingest
  commit, and contention between concurrent ingests.
- **One inventory table per project.** One read for a location's datasets, but every
  dataset's refresh would commit to the same table and conflict, and dropping a dataset would
  leave its rows behind. A table per dataset matches ADR-0001.
- **Series-level rows only.** Smaller, but a gage's monthly coverage, the most useful thing the
  Locations tab could show, would then need a source scan.
- **A query per request.** Exact and fresh, but a location's lookup would scan every dataset,
  seconds to minutes on the large ones, behind a 15 s gateway timeout.

## Notes

- **Tenant projects:** platform flows can't write them (Polaris), so this covers `public`. A
  tenant inventory would be refreshed by a control-plane job, as runs are; deferred until
  someone needs it.
- **Granularity:** months, decided 2026-12-02. The overall rows match legacy
  `configurations_by_location` (first and last times per location and configuration); the month
  rows add coverage over time, which it never had. Day rows (which days are missing, for
  completeness checks) would be ~30× the rows; that's a feature of its own if wanted.
- **Refresh:** every 6 hours, decided 2026-12-02.
- **Registration:** automatic with each new timeseries dataset (in system projects), decided
  2026-12-02.
