# ADR-0010: Series identity — `series_key`, locations as a linked layer

- **Status:** Accepted (ratified by the team, 2026-11-13)
- **Date:** 2026-11-10
- **Deciders:** TEEHR team
- **Related:** #133, [phased plan](https://claude.ai/artifact/NDYWNmX5biKrBvPuZAdsNE), ADR-0001 (layout), `../warehouse-data-model.md`, `../spec-schema-v0.md`

## Context

Timeseries today are keyed by `location_id`, which assumes every series is a location. The
project-based platform brings arbitrary, multi-domain data — energy demand, grid nodes, zonal
series — where the series identifier is **not** a location and does not reference the `locations`
table. `location_id` is a misnomer in the general case, and it conflates the timeseries identity
with geography.

[VeriRace](https://github.com/mgdenno/verirace) models this cleanly: the atomic unit is a
**series** (`series_key`); a location is a linked attribute, not the identity — "a gage is just one
kind of series."

## Decision

- The `timeseries` fact identity is **`series_key`** (not `location_id`).
- A **`series` catalog** table holds per-series attributes, including an **optional `location_id`**
  paired with an explicit **`location_layer`** that together FK into a specific `locations` layer
  (explicit, not inferred from an id prefix, so it resolves unambiguously when a namespace has
  several layers), plus free-form attributes used for grouping/pairing.
- **`locations`** is a geo layer (`location_id → geometry`), linked **from the series catalog**, not
  referenced by the fact table. It can be shared (in `public`) across datasets.
- **Pairing is series↔series:** a `crosswalk` links one `series_key` to another (the spec assigns
  which is `primary` vs `secondary`), or `on_attribute` matches a shared series attribute. Never a
  location join.
- `location_id` survives as the **catalog FK** where a series is geographic — correct where it is
  actually a location, absent where it is not.

## Consequences

- **Positive:** general across domains (hydrology, energy, anything compared pairwise); honest
  naming; geometry is shareable and resolved on demand (`series → location → geometry`). Hydrology
  is unaffected — `series_key` = the gage id and `location_id` lives in the catalog, still available
  to `group_by`.
- **Negative / cost:** a conceptual shift from the location-centric model the team knows; one extra
  catalog join to pull geographic attributes; `location_id` moves out of the fact rows.
- **Tradeoff accepted:** re-learning the identity and an extra join, in exchange for a model that
  does not assume every series is a place.

## Alternatives considered

- **Keep `location_id` as the fact key.** Breaks for non-geographic series and bakes a hydrology
  assumption into the core model. Rejected.
- **Keep `location_id` but document that it "may not be a location."** Same conflation, dishonest
  name. Rejected.

## Notes

- Follows ADR-0001 (table-per-dataset): `series`, `locations`, and `crosswalks` are their own
  typed datasets.
- `interval` is per-series (in the `series` catalog), nullable for instantaneous data, with a
  dataset default — decided here. Open: whether the `series` catalog is per-dataset or
  per-namespace.
- **Paired column prefix — decided: `primary_*` / `secondary_*`** (shared with VeriRace, 2026-11-12).
  Chosen over `obs_*`/`pred_*` because either dataset can occupy either slot (any dataset can be the
  reference), while the roles are **not symmetric** in the math — the primary side is the
  reference/baseline for bias, skill, and NSE — so the names mark the asymmetric role without
  implying one side is "observed." The spec's `inputs` keys match: `primary` / `secondary`.
- **Amended 2026-11-15 (data model v1, #182):** the location id is renamed **`location_key`**
  (VeriRace's name, which specs reference). A series points into a layer through
  `(location_layer, location_key)` in the series table, per series as decided here, with a
  dataset-level default layer (VeriRace sets the layer per dataset only; specs that use the
  dataset's layer behave the same on both). The series table's per-series `interval` is replaced by
  ADR-0012's `period` (an optional per-series override) and optional `resolution`.
- **Amended 2026-12-14 (native location keys, #357; agreed with Matt, 2026-12-11):** a key is the
  source's own ID, lowercased: `usgs-01646500` (as USGS writes it), `4512772` (an NWM reach),
  `anaw1` (an NWPS gauge). Source and model version live in the dataset, not in a key prefix, so
  NWM 3.0 and 3.1 each keep their own series table and crosswalk. A layer's keys are unique within
  the layer, and `(location_layer, location_key)` identifies a location. Without prefixes, keys from
  different sources or versions can match by chance: a 3.0 crosswalk on 3.1 data would pair the
  8,028 reach IDs the two share and give 487 gauges the wrong reach, where prefixed keys gave no
  pairs. So keys match only within a named context, wherever keys are joined (teehr-core's
  planner, local or on the platform, and dashboards): a crosswalk must link the primary's series
  table to each secondary's (a persistence or blend's forecast included), either way round; a
  derived dataset must be built from the primary's series table; keys pair on `series_key` or
  `location_key` only within a location layer (or, with none, a series table), with a warning when
  inputs share none. Where a name is missing, the check refuses rather than skips. Loading a layer
  refuses repeated keys. teehr-core's `tests/test_key_collisions.py` covers each join. This
  differs from VeriRace (ADR-0011), and is listed in teehr-shared-eval-spec's known differences.
