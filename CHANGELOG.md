# Changelog

## Unreleased (gridded runs: weights and mean areal)

### Summary
- New run kinds for gridded work, started with `POST /v1/projects/{name}/runs`: `kind: weights` builds a layer's
  coverage weights on an Icechunk repo's grid and writes them to the project's `weights` dataset (registered on the
  first run). The run acts as its caller, like evaluation runs.
- `kind: mean_areal` averages a repo variable over a layer's polygons with those weights, for the written steps in a
  window (`start`, `end`), into a timeseries dataset whose location layer is that layer. One commit replaces the
  window's steps, so a rerun replaces rather than duplicates. It refuses weights built from polygons the layer has
  since changed, and converts the variable's unit (its `units` attribute, or `unit`) to the dataset's.
  A dataset's first mean areal run records its source (repo, variable, grid), shown as the dataset's `mean_areal`;
  runs from another source are refused (422), so one dataset never mixes sources. A forecast's windows follow the
  dataset's period: an `absolute` period stores them, a `duration` one ending at value_time needs every lead to
  cover its length.
- `/runs` covers every kind: get, logs and cancel work for any run, and `GET /runs` takes `kind` (repeatable;
  default `evaluation`, so it lists what it did before). A run shows its `kind`, and a gridded run its `task`.
- A mean areal run of several segments fans out across pods like an evaluation run (ADR-0017): the shard queue now
  belongs to the job, so any job kind can use it.
- Icechunk repos are registered in projects like datasets (`/v1/projects/{name}/repos`): where a repo is, its grid,
  variables and the steps written. Ingests report each commit (`POST .../repos/{repo}/writes`), which keeps the entry
  current. Gridded runs name a registered repo (`<name>` or `public.<name>`) and are checked against it when they
  start: an unknown repo or variable, another grid or a window with nothing written is a 422, not a failed pod.

### What Changed
- `control-plane/src/routes/runs.py`, `src/routes/gridded_runs.py`, `src/models.py`,
  `migrations/versions/0028_run_kinds.py`: every run is a row of `runs`, which gains a `kind` (`evaluation`,
  `weights`, `mean_areal`), and the run routes serve every kind; `POST /runs` starts weights and mean areal runs
  (`gridded_runs.py` checks what they're asked and starts their jobs). Evaluation runs still start at
  `POST /evaluations/{slug}/runs`, and their plan and results routes stay evaluation-only. `RunOut` gains `kind` and
  `task` (none for evaluation runs).
- `control-plane/src/routes/jobs.py`: what routes that start jobs share (the token's role check, starting the job
  as the caller, deleting it if its row isn't saved), used by evaluation runs, uploads, tiles and gridded runs; and
  what runs share (sync with the job, get, list, logs, cancel), for the kinds a route asks for. The token message now points
  to `/provision` everywhere, and tiles builds delete their job if the build isn't saved.
- `control-plane/src/jobs/mean_areal.py`: the mean areal job, on teehr-icechunk's zonal orchestration and
  teehr-core's `TimeseriesOutputs`. Each commit records its lineage (repo,
  grid, layer, weights and their snapshots). `src/jobs/reads.py`'s `CallerCatalog` gives worker processes the
  catalog as the caller.
- `control-plane/src/models.py`, `src/shards.py`, `src/routes/job_grants.py`, `migrations/versions/0029_job_shards.py`:
  `run_shards` becomes `job_shards` (keyed by job) and the plan moves from `runs` to `jobs`; queues of runs going
  during the upgrade move with them. `src/jobs/mean_areal.py`'s `SegmentQueue` is teehr-icechunk's `Runner` on that
  queue: each segment is written as its claim's attempt, so a pod that lost its claim adds nothing to the commit.
- `control-plane/src/routes/repos.py`, `src/models.py`, `migrations/versions/0031_repos.py`: the gridded module's
  `repos` and `repo_writes` tables and routes. Registering and reporting don't touch the repo: the ingest reads what
  it holds (teehr-icechunk's `repo_info`) and sends it. Reports are for service accounts and platform admins, as
  dataset write reports are. A run's task names its repo as `{project, name, ref}`, and a run that doesn't give
  `variable` or `grid_name` takes them from the entry. xpublish-api is unchanged: it still lists repos by prefix and
  vends their credentials, so jobs open a repo by its name there.
- `control-plane/src/jobs/weights.py`, `src/jobs/repos.py`: the job reads the grid with teehr-icechunk's reader, the
  layer from the warehouse, and writes with teehr-core's `WeightsDatasets`. It opens repos with read-only credentials
  xpublish-api gives its caller (`/api/auth/icechunk-credentials`), refreshed before they expire; job pods still have
  no cloud identity. Local S3 has no STS, so on local jobs read with `local-s3-secrets`' keys.
- `control-plane/src/registry.py`, `src/modules.py` (ADR-0028): the control plane is a platform and modules
  (evaluation, gridded, uploads) that register their routes, job kinds and run kinds. The job grant, `kube`, the
  pod's entry and `/runs` read the registry instead of branching on kinds; `POST /runs`' body is built from the
  registered run kinds. Evaluation runs' plan, results, `/run-table` and `/work` routes move to
  `src/routes/evaluation_runs.py`; the shard queue a job's pods work moves to `src/jobs/shard_queue.py`; helpers
  modules share lose their underscore. No change to the API.
- `control-plane/src/config.py`, `manifests/configmap.yaml.tpl`: `CONTROL_PLANE_MODULES` (`var.controlPlane.modules`)
  says which modules a deployment serves; empty, every module. A module that's off has no routes, and its jobs and
  runs can't start.
- `control-plane/migrations/versions/0030_evaluation_job_kind.py`, `src/jobs/run.py`: an evaluation run's job kind is
  `evaluation` (was `run`), so every run's job kind is its run kind; its pod reads its task under `evaluation`.
  Registering a run kind without a job kind of its name fails.
- `.github/workflows/control-plane-ci.yml`, `control-plane/pyproject.toml`: CI for the control plane (ruff, the
  tests with the gridded extra, the contract snapshot, and that the main image starts without that extra), and
  import-linter contracts for the module boundaries: the platform imports no module, and modules don't import each
  other.
- `control-plane/Dockerfile`, `garden.yaml`: the image is built a second time with `GRIDDED=1` (the `gridded` extra:
  teehr-icechunk), as `teehr-control-plane-icechunk`, which gridded jobs run from (`GRIDDED_JOB_IMAGE`).
- `xpublish-api/manifests/configmap.yaml.tpl`: accepts tokens for `teehr-control-plane-jobs`.
- `control-plane/gai.conf`, `Dockerfile`: the control-plane images prefer IPv6 like the other images, so gridded
  jobs' reads of GCS-referenced repos (NWM 2.0–3.0) skip the NAT gateway on teehr-hub-use1.

### Why
- One path for weights and mean areal for platform and user work: control-plane runs, with control-plane
  fan-out, in place of Prefect flows (teehr-hub #707). Ingests and overviews stay on Prefect and are the only writers
  of repos.

### Upgrading
- Gridded runs need `GRIDDED_JOB_IMAGE` and `XPUBLISH_INTERNAL_URL`; without them `POST /runs` answers 503.
- Gridded runs need their repo registered (teehr-hub's `v1-sync-repos` flow registers repos by name), and name a
  repo in `public` as `public.<name>`.
- Clients: the run response gains `kind` and `task` (additive); `GET /runs` lists evaluation runs as before unless
  `kind` asks for others.
- teehr-core and teehr-icechunk are pinned to branch commits (teehr-core #50 plus segment attempts, teehr-icechunk
  segment attempts); they move to main commits before merge.
- Deploy when no evaluation run is going: a run started before the upgrade whose pods start after it fails (its
  pods read the task's old key); rerun it.
- Nothing to set to keep every module on. An unknown name in `CONTROL_PLANE_MODULES` stops the control plane at
  startup.
- Fan-out is off unless `JOB_RUN_MAX_PODS` is set, as for evaluation runs (`RUN_SHARDS_PER_POD` segments a pod).

## Unreleased (one reader for gridded repos)

### Summary
- xpublish-api and the notebook client (`icechunk_access`) read Icechunk repos with teehr-icechunk's reader,
  `teehr_icechunk.read`, instead of their own copies of the repo contract.

### What Changed
- `xpublish-api/src/provider.py`, `src/main.py`: repos open with `read.open_repo` (anonymous access to virtual chunk
  sources) and groups with `read.open_data`; the grid spec, data group, overview levels and written slots come from
  the reader. Serving tweaks (no dask, no cache, the T axis on `reference_time`) stay here.
  xpublish-api no longer creates an empty placeholder repo when a listed prefix has none: it only reads repos (its
  EKS role is read-only), and only ingests write them.
- `jupyterhub-docker/icechunk_access/icechunk_access.py`: `open_icechunk_repo` and `open_icechunk_dataset` use the
  reader. `open_icechunk_dataset` still opens with dask (`chunks="auto"`) and keeps only written steps by default.
- `xpublish-api/pyproject.toml` and `jupyterhub-docker/Dockerfile.jupyter-driver`: install teehr-icechunk (archive
  pinned by SHA; the driver installs it with teehr) and `icechunk~=2.4.1` (was `~=2.2.2`), the version it requires.

### Why
- One reader for the platform, notebooks and outside users (teehr-hub #707, alongside Phase 3). A change to the repo
  contract is now a teehr-icechunk change and a pin bump here.

### Upgrading
- teehr-icechunk is pinned to teehr-icechunk #25's branch commit; it moves to its main commit before merge.
- Repos written with icechunk 2.1–2.4 read the same on 2.4. The Spark executor stays on icechunk 2.1 for now.

## Unreleased (gridded v1 domains, weights and geometry hashes)

### Summary
- New public domain rows for gridded data: periods `three_hours_ending` and `six_hours_ending`, unit `mm/s` (also
  spelled `mm s-1`, `mm s^-1`) and variable `precipitation_rate`.
- A `weights` dataset type: a layer's coverage of a grid's cells, for mean areal values. A project has at most one
  per layer and grid, found with `GET .../datasets?layer=<layer>&grid_name=<grid>`. It has no key: writes overwrite
  it whole, or some polygons' rows with a `location_key` filter.
- New layers get a `geometry_hash` column, computed on write.

### What Changed
- `control-plane/migrations/versions/0027_gridded_domains.py`: seeds the new periods, unit and variable.
- `control-plane/src/schemas.py`, `src/routes/datasets.py`: register a `weights` dataset with its `layer`,
  `grid_name` and `weights_method`. Its columns and sort come from teehr-core (`weights_columns()`, `WEIGHTS_SORT`);
  responses carry the metadata under `weights`. Its table records `teehr.geometry_hash_method`.
- `control-plane/src/routes/datasets.py`: a second `weights` dataset for the same layer and grid in a project is
  refused (409). Listing datasets takes `kind`, `layer` and `grid_name` filters.
- `control-plane/src/refs.py`: a layer can't be deleted while weights refer to it.
- `control-plane/src/geometry.py`: layer writes use teehr-core's `prepare_layer` (moved there, so notebooks and jobs
  fill bounds and hashes the same way), which fills `geometry_hash` when the layer has the column. New layer tables
  record `teehr.geometry_hash_method`.

### Why
- Gridded v1 integration (teehr-hub #707), Phase 1. The hash lets weights tell which polygons changed since they were
  built.

### Upgrading
- Needs teehr-core with `weights_columns`, `WEIGHTS_SORT`, `prepare_layer` and `teehr_core.model.geometry` (pinned
  to teehr-core #50's branch commit; moves to its main commit before merge).
- Layers registered before this have no `geometry_hash` column: writes to them work as before.

## Unreleased (classed tile styles for snow)

### Summary
- Tiles take `style=classed/<variant>`, which colors each pixel by the class its value falls in, so classes can have
  uneven breaks. Four variants: `nohrsc_depth` and `nohrsc_swe` (NOHRSC's snow classes and colors) and
  `contrast_depth` and `contrast_swe` (the same classes in a color-blind-safe palette).

### What Changed
- `xpublish-api/src/classed_renderer.py`: the `classed` renderer, extending xpublish-tiles' raster renderer and
  replacing only its coloring, plus the class sets. The legend's JSON has `type: "classed"` with a `classes` list,
  and `stops` that give each class's color at both its edges. The legend isn't drawn as an image (422).
- `xpublish-api/src/main.py`: registers the renderer.

### Why
- The raster style spreads a colormap linearly over `colorscalerange`, in 256 steps. NOHRSC's breaks run from 1 mm to
  2000 mm (SWE) and 10 mm to 20 m (depth), so the shallow classes merged.

### Using it
- Pass `colorscalerange` as the variant's first and last break in the data's stored units: 1–2000 mm for SWE,
  10–20000 mm for depth. The breaks between are placed in proportion, which handles stored units other than mm.
- Values below the first break follow `belowmincolor` (`transparent` hides them, as NOHRSC shows no snow). Values
  above the last follow `abovemaxcolor`.
- The variants don't appear in a dataset's style list in the tiles metadata, which xpublish-tiles fixes at `raster`
  and `polygons`. Clients name them directly.

## Unreleased (configurable SMTP auth)

### Summary
- A project can turn off Keycloak's SMTP login with `smtp.auth: "false"`, to send through a relay that takes no
  login (#354, RTIInternational/teehr-fved#263). Projects that leave it unset keep `"true"`.

### What Changed
- `keycloak-bootstrap/manifests/smtp-configmap.yaml.tpl`: adds `smtp-auth`, from `${var.smtp.auth || 'true'}`.
- `keycloak-bootstrap/manifests/bootstrap-job.yaml`: passes it to keycloak-config-cli as `SMTP_AUTH`.
- `keycloak-bootstrap/manifests/realm-configmap.yaml.tpl`: `smtpServer.auth` reads `$(env:SMTP_AUTH)` instead of
  `"true"`.

### Why
- FVED's local environment sends through RTI's internal relay, `rtismtp.rti.org`, which takes no login, as nFlow
  does. With `auth` fixed at `"true"`, Keycloak expects a username and password.

## Unreleased (API accepts colons in IDs)

### Summary
- The API accepts IDs containing colons, such as NRCS station triplets (`nrcs-09211150:WY:USGS`), instead of
  returning a 500 (#352, RTIInternational/teehr-fved#257).

### What Changed
- `api/src/database.py`: `sanitize_string` allows `:` in addition to letters, digits, `_`, `-` and `.`.

### Why
- NRCS observations are stored under station triplets, so the FVED water supply view couldn't load them.
- A colon is safe because queries reach Trino as plain text with no placeholder substitution, and Trino has no
  `:name` or `::` syntax. The docstring records this assumption.

## Unreleased (HEFS-FEWS profile images)

### Summary
- The remote profile generator takes the HEFS-FEWS images from the deploy target's registry instead of the
  us-east-2 registry (#268).
- The HEFS-FEWS v0.3.x choice uses hefs-fews-hub `v0.3.3`, which reads the HEFS data from the new us-east-1
  bucket (RTIInternational/hefs-fews-hub#19, RTIInternational/teehr-cloud-platform#41).

### What Changed
- `jupyterhub-profiles/generate_profile_list.py`: HEFS-FEWS images are
  `${var.remoteCluster.ecrRegistry}/hefs-fews-hub:...`, the same reference teehr-hub's generated `.tpl` has used
  since RTIInternational/teehr-hub#488.
- `HEFS_V031_IMAGE` renamed to `HEFS_V033_IMAGE` and moved from `v0.3.1` to `v0.3.3`.

### Why
- RTIInternational/teehr-hub#488 changed only the generated `.tpl`, so regenerating the profile list would have
  reverted it to us-east-2.
- `v0.3.1` reads from `ciroh-rti-hefs-data` in us-east-2, so every read crossed regions.

## Unreleased (Icechunk on Spark executors)

### Summary
- The Spark executor image can read Icechunk repos and Zarr stores, so client repos can run gridded mean areal
  tasks on executors (RTIInternational/teehr-hub#521).

### What Changed
- `spark/docker/Dockerfile.spark-executor` installs `icechunk~=2.1.2`, `xarray<2026.9` and `rioxarray~=0.23.0`
  with teehr, matching the client repos' `Dockerfile.prefect-teehr`, and checks the imports at build time.

### Why
- Large mean areal backfills (AORC, GEFS) run as Spark `mapInArrow` tasks that read the source grids directly.

## 2026-11-10 (#141 prefer IPv6 in images)

### Summary
- The xpublish-api, Jupyter driver and Spark executor images prefer IPv6 for hosts that offer it, so on a
  cluster with IPv6 egress (teehr-hub-use1) their GCS and other dual-stack traffic skips the NAT gateway
  ([#140](https://github.com/RTIInternational/teehr-cloud-core/issues/140)).

### What Changed
- New `gai.conf` in `xpublish-api/`, `jupyterhub-docker/` and `spark/docker/`, copied to `/etc/gai.conf`. The
  same file is in the teehr-hub Prefect image.

### Why
- glibc puts IPv4 first for pods, whose IPv6 address is private (`fd00::`). Clusters without IPv6 (FVED, kind)
  are unaffected.

## 2026-10-23 (backfill users into a group)

### Summary
- `scripts/add-users-to-group.sh` adds every existing realm user to a Keycloak group (default
  `icechunk-read-only`), for deployments enabling icechunk access rules with existing users.

### What Changed
- New `scripts/add-users-to-group.sh`, with `DRY_RUN=1`. It skips users already in the group, so it's safe to
  re-run.
- `docs/icechunk-access-control.md` and `README.md` describe the backfill steps. `README.md` and
  `docs/polaris-access-control.md` note `GROUP=teehr-read-only` for Iceberg read-only access.

### Why
- `defaultGroups` only applies to new users. teehr-hub's users all predate `/icechunk-read-only`, too many to add
  in the Keycloak console by hand.

## 2026-10-19 (#98 deploy targets)

### Summary
- Cluster-specific deployment values now come from a per-cluster deploy target file, so one deployment can target
  more than one cluster (RTIInternational/teehr-hub#462).

### What Changed
- `docs/platform-app-deployment-contract.md`: deploy target files (`deploy-targets/<target>.yml`, a Garden varfile
  chosen by `DEPLOY_TARGET`) replace `configs/deploy.remote-aws-srvs.yaml`; lists required and optional keys.
- `scripts/validate-deploy-contract.sh` validates a target file and checks the context ARN against the region
  and cluster name. Deployment workflows calling it need updating.
- Polaris `AWS_REGION` comes from `var.aws.region` instead of a hardcoded `us-east-2`.
- us-east-2 defaults in the project template and Spark tests changed to us-east-1.

### Why
- Adding a Garden environment per cluster would mean editing every `environment.name == "remote"` check here,
  which affects all deployments.

## 2026-07-07

### Summary
- Completed post-migration cleanup after platform infrastructure code was moved to `teehr-cloud-platform`.
- Removed platform-oriented and remote-only artifacts that no longer belong in `teehr-hub`.
- Added Garden variables in `project.garden.yml` required to support deployment to other platforms (AWS infrastructure)
- Updated docs to clarify local app workflow vs. remote platform responsibilities.

### What Changed
- Removed `teehr-hub` Terraform directory after code was moved to the platform repo.
- Removed migrated platform modules for autoscaler and contour.
- Removed remote cert-manager for remote usage in this repo while leaving the local path.
- Cleaned stale references in docs/configs and removed no-longer-needed helper/config files tied to old flow.

### Why
- Split the application code from the platform code to allow the application to more cleanly be extended to other platforms.
- Keep `teehr-hub` focused on application deployment and local development workflows.
