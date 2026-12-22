# ADR-0026: Vector tiles (PMTiles) for layers, built by a job, served through the API

- **Status:** Proposed
- **Date:** 2026-12-07
- **Deciders:** TEEHR team
- **Related:** ADR-0011 (interface parity with VeriRace), ADR-0014 (API jobs as Kubernetes Jobs),
  ADR-0019 (change detection), ADR-0020 (membership is the one source of access), ADR-0023
  (derived data rebuilt from changes), `docs/design/layers-and-crosswalks.md` ("Map tiles
  (PMTiles) for large polygon layers stay deferred")

## Context

A layer is an Iceberg table of places: `location_key`, `name`, a WKB `geometry`, its bbox columns
and attributes. Maps read it whole today: the dashboards' map panel and the gage pickers fetch
every row's geometry (`…/datasets/{layer}/data`, or GeoJSON) and draw it in the browser. That
works for points: `public.usgs_gages` is ~30k gages. It doesn't for polygons and lines: a basin
layer, HUC boundaries, a reach network. Their geometry runs to hundreds of MB, every vertex at
every zoom, before the map can draw anything. Projects can upload such layers now (uploads take
GeoParquet, GeoJSON, Shapefile and GeoPackage), and a map panel over basin-level results needs
their shapes.

Vector tiles fix this: features cut into tiles per zoom, simplified and thinned at low zooms,
fetched only for the view. PMTiles keeps a whole tile set in one file that a map reads by HTTP
range requests, so no tile server is needed. VeriRace builds a PMTiles archive per layer with
tippecanoe whenever the layer changes, and serves it through its API.

The forks: **prebuilt archives or tiles cut on request**, and for prebuilt ones, **where they live
and who reads and writes them**, since a file outside Iceberg isn't covered by the catalog's
vended credentials.

## Decision

We will build a **PMTiles archive per layer** with tippecanoe, in a control-plane job, store it
in the control plane's own bucket, and serve it through the API by byte range after the usual
read check.

### Building

- **What:** every layer with geometry, from one snapshot of its table: geometry in EPSG:4326, and
  each feature's `location_key` and `name` only (a map joins results to features by the key and
  shows the name). Other attributes stay in the table: in every tile at every zoom, the USGS
  gages' 80 attributes made a 59 MB archive.
  tippecanoe options by geometry type, as VeriRace's: points all kept (`-r1`); lines and polygons
  thinned or coalesced where a tile is too big, shared polygon borders simplified alike; the
  deepest zoom guessed from feature spacing, with a floor (12 points, 10 lines, 8 polygons).
- **Where:** a job (ADR-0014), in the control-plane image, which gains tippecanoe (2.x, which
  writes PMTiles). The job reads the layer as the user who started it (as other jobs read), writes
  a FlatGeobuf, runs tippecanoe, and uploads the archive to a **presigned URL** the control plane
  gives it, as upload jobs already read staged files. The job never holds bucket credentials.
- **When:**
  1. after an upload ingests into a layer: the ingest job builds the tiles as its last step (a
     failure is logged on the upload, not fatal: the layer still works without tiles);
  2. on request: `PUT …/datasets/{layer}/tiles` starts a build job (write role) and returns it,
     or returns at once if the tiles are already of the table's current snapshot. Writes through
     `POST …/data` don't build: the next `PUT` does.
  3. for system projects' layers, a scheduled deployment flow calls `PUT` on each of them. They're
     written by notebooks and flows alike, so one sweep covers every writer, and a call for tiles
     that are current starts nothing.
- **Recorded:** each build is a row (`layer_tiles`: job, status, snapshot, features, size,
  error); the layer's metadata gains `tiles: {snapshot_id, features, bytes, built_at, kind}` from
  its latest succeeded build, `kind` being the geometry (`point`, `line`, `polygon`). The
  archive's one layer is named after the dataset.

### Storing

In a **bucket of their own** (`controlPlane.tilesBucket`; Terraform output
`layer_tiles_bucket`), at `<project id>/<dataset id>/<build id>.pmtiles`, reached like
upload staging (the control plane's role on AWS, RustFS's `tiles` bucket on KinD). Not the
staging bucket: its lifecycle rule expires every object after days, and upload keys share no
prefix a rule could leave out. Not the warehouse: Polaris vends credentials for tables, not
for loose files, and table maintenance deletes files it doesn't know under table locations.
The tiles bucket has no expiry. Deleting a layer, or its project, deletes its tiles; a new
build's archive replaces the old one (deleted once the new one is recorded).

### Serving

`GET …/datasets/{layer}/tiles.pmtiles` (read role, the same check as reading the layer) serves the
archive, whole or by `Range`, with `ETag` the snapshot and `Cache-Control: private, max-age` long,
since an archive at a snapshot never changes. 404 until tiles are built. Bytes pass through the
API, as VeriRace does; a map's range requests are small (a header, a directory, then a few tiles).

`DatasetOut` for a layer says whether tiles exist and of which snapshot, so a client knows to use
them, and whether they're behind the table.

### Using

- **Web app:** MapLibre with the `pmtiles` protocol (already a dependency for the gridded
  dashboard). The dashboards' map panel draws a layer from tiles when it has them, colouring
  features by joining results on `location_key`. Point layers keep reading rows (key, name and
  geometry): 30k gages are a couple of MB, which MapLibre draws as GeoJSON, and tiles wouldn't
  load much less, since every point is kept at every zoom.
- **CLI / SDK:** `teehr datasets tiles <layer> [-p project]` (build) and `--out file.pmtiles`
  (download), for QGIS and other tools.

## Consequences

- **Positive:** polygon and line layers become usable on maps, in the dashboards and anywhere
  else; map loads stop scaling with a layer's size; no tile server to run; parity with VeriRace's
  approach and tile options. Access stays one check (the layer's read role), and no new
  credentials reach jobs or browsers.
- **Negative / cost:** tippecanoe in the control-plane image (a native binary to keep current);
  a build per layer change (seconds for gage points, minutes for a national basin set); tile bytes
  through the API pods; a second copy of each layer's geometry, outside the warehouse, that can
  fall behind the table until the next build (the metadata says when it has).
- **Tradeoff accepted:** prebuilt tiles lag writes that don't trigger a build (`POST …/data`)
  until someone calls `PUT …/tiles`. Building on every write would make each small append pay for
  a full rebuild.

## Alternatives considered

- **Tiles cut on request** (`/tiles/{z}/{x}/{y}.mvt` from the table with DuckDB's `ST_AsMVT`,
  using the bbox columns to read only a tile's features). Always current, nothing stored, no
  native tool. But every tile is an Iceberg read; low zooms read most of a layer and still need
  simplification and thinning that tippecanoe does far better; and caching needs a tile cache
  anyway. Worth revisiting if layers change faster than builds can follow.
- **Archives in the warehouse bucket next to the table.** Keeps data together, but needs
  credentials Polaris doesn't vend for loose files, and table maintenance would treat them as
  orphans.
- **Presigned redirects instead of proxying bytes.** Takes load off the API, but a 302 per range
  request, and range and CORS handling across the redirect varies by browser. Can come later
  behind the same URL.
- **GeoJSON simplified per zoom by the API.** Simpler than tiles, but still whole-layer payloads
  at each zoom, and no thinning by density.

## Notes

- Tiles are built for point layers too (cheap, and useful in QGIS), but the web app draws only
  lines and polygons from them.
- Open: a size limit for layers built in a job, and the job's memory (tippecanoe streams; the
  FlatGeobuf written first is about the geometry's size).
- Open: the gridded dashboard's own PMTiles (teehr-hub's `create_vector_tiles` flow) are separate
  and stay so; this is for layers.
- Phasing: (1) build job, storage, `PUT`/`GET` routes and metadata, with tests; (2) the ingest job
  builds after a layer upload; (3) web app map panel uses tiles; (4) CLI; (5) a scheduled flow
  keeps system projects' layers' tiles current.
- 2026-12-22: a layer may have **tile settings** (`tile_settings`, set when it's registered or by
  `PATCH`): `min_zoom`, `max_zoom`, up to 10 of its attributes carried in every feature besides
  key and name, and `keep_all` (every feature at every zoom: none thinned, merged or dropped for
  size, so tiles grow instead). Unset, tiles are built as above. They're for dense polygon layers
  (the hydrofabric's 831,777 divides: at zooms 0–3 they'd be merged and slow to build) and click
  to delineate (each divide's nested-set pair in its tiles, none dropped). Builds read them from
  the layer, so every build of it (drain, upload, `PUT`) uses the same ones; after a change,
  `PUT …/tiles?force=true` rebuilds now.
