"""Mean areal values of a layer's polygons from an Icechunk repo's grid, computed in a
job as its caller (ADR-0021).

The job reads the layer's weights on the repo's grid (refused when polygons changed
since they were built), has teehr-icechunk average the grid variable over each polygon
for every written step in the run's window, and writes the means with teehr-core's
``TimeseriesOutputs`` into a timeseries dataset keyed by the layer: one commit that
replaces the window's steps, so a rerun replaces rather than duplicates. Values are
converted from the variable's unit to the dataset's. One pod for now: its segments run
one after another, each in worker processes.

teehr-icechunk is imported where it's used: only the gridded image has it.
"""

import logging
import shutil
import tempfile
import time

import pandas as pd
import pyarrow as pa

from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.load import _described, _units
from src.jobs.reads import CallerCatalog, CatalogAccess
from src.jobs.repos import open_repo
from src.jobs.weights import _grid_name
from src.jobs.writes import report

log = logging.getLogger(__name__)

#: Append-axis steps per segment (rounded up to whole shards), as teehr-icechunk's.
SEGMENT_STEPS = 365
#: Memory (GB) a worker process plans its reads for.
TASK_MEMORY_GB = 2.0


def mean_areal(client: GrantClient, task: dict) -> dict:
    """A mean areal job: compute and write the values its task names; returns what
    was written."""
    from teehr_core.warehouse import TimeseriesOutputs, WeightsDatasets
    from teehr_icechunk import read, zonal
    from teehr_icechunk.mean_areal import run_mean_areal, stage_weights, zonal_work
    from teehr_icechunk.segments import InProcessRunner

    started = time.perf_counter()
    spec, project = task["mean_areal"], task["project"]
    layer, name, variable = spec["layer"], spec["dataset"], spec["variable"]
    session = open_repo(client, task, spec["repo"]).readonly_session(branch="main")
    grid_spec = read.read_grid_spec(session.store)
    grid_name = _grid_name(grid_spec.grid_name, spec.get("grid_name"))
    grid = read.open_data(session.store, decode_coords="all", chunks=None)
    if variable not in grid.data_vars:
        raise LoadFailed([f"'{spec['repo']}' has no variable '{variable}'"])
    da = grid[variable]
    y_dim, x_dim = grid.attrs["spatial:dimensions"]
    weights = _on_grid(spec["weights"], grid_name, layer["ref"])

    ts = _described(client, project, name)["timeseries"]
    given = spec.get("unit") or da.attrs.get("units")
    if not given:
        raise LoadFailed([f"'{variable}' has no units attribute: give unit"])
    source, target = _units(client, project, given, ts["unit"])

    catalog = CallerCatalog(
        CatalogAccess.from_task(task["catalog"]), client.base_url, client.grant
    )
    weights_snapshot, layer_snapshot = _current(catalog, weights, layer)
    rows = WeightsDatasets(
        catalog, project, {(grid_name, weights["layer"]): weights["ref"]}
    ).read(grid_name, weights["layer"])
    log.info("%s on %s from %s at %s: %d weights (snapshot %s)", variable, grid_name,
             spec["repo"], session.snapshot_id, rows.num_rows, weights_snapshot)  # fmt: skip

    staging = tempfile.mkdtemp(prefix="mean-areal-")
    try:
        staged = stage_weights(da, rows, staging, y_dim)
        outputs = TimeseriesOutputs(
            catalog, project, name,
            run_id=task["job"].replace("-", ""), producer=f"job:{task['job']}",
            keys=[str(k) for k in staged.location_keys],
            properties={
                "teehr.repo": spec["repo"],
                "teehr.repo-snapshot": session.snapshot_id,
                "teehr.variable": variable,
                "teehr.grid-name": grid_name,
                "teehr.layer": layer["ref"],
                "teehr.layer-snapshot": str(layer_snapshot or ""),
                "teehr.weights": weights["ref"],
                "teehr.weights-snapshot": str(weights_snapshot),
                "teehr.min-coverage": str(spec["min_coverage"]),
            },
        )  # fmt: skip
        work = zonal_work(
            da, grid_spec, outputs, staging, y_dim=y_dim, x_dim=x_dim,
            start=_utc(spec["start"]), end=_utc(spec["end"]),
            scale=source.to_si / target.to_si,
            offset=(source.offset - target.offset) / target.to_si,
            min_coverage=spec["min_coverage"], task_memory_gb=TASK_MEMORY_GB,
        )  # fmt: skip
        if work is None:
            raise LoadFailed([f"'{spec['repo']}' has no written steps from "
                              f"{spec['start']} to {spec['end']}"])  # fmt: skip
        run_mean_areal(work, InProcessRunner(), SEGMENT_STEPS)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    written = outputs.written
    if written is None:
        raise LoadFailed(["the run wrote nothing"])
    column, times = _steps(work.written, work.dim)
    value_times = zonal.step_columns(work.written, work.dim, work.lead_windows)
    months = sorted(set(pd.DatetimeIndex(value_times["value_time"]).strftime("%Y-%m")))
    first, last = (f"{t:%Y-%m-%dT%H:%M:%S}" for t in (times.min(), times.max()))
    where = f"{column} >= '{first}' AND {column} <= '{last}'"
    report(client, name, "overwrite", where, written.rows, written.snapshot_id,
           months=months, unit=source.symbol, series_added=written.series_added,
           notes=[f"{variable} of {spec['repo']} at {session.snapshot_id} over "
                  f"{layer['ref']} ({weights['ref']} at {weights_snapshot})"])  # fmt: skip
    seconds = round(time.perf_counter() - started, 1)
    log.info("wrote %d values of %d steps to %s (snapshot %s, %.1fs)", written.rows,
             len(work.written), name, written.snapshot_id, seconds)  # fmt: skip
    return {"dataset": name, "grid_name": grid_name, "rows": written.rows,
            "steps": len(work.written), "snapshot_id": written.snapshot_id,
            "series_added": written.series_added, "months": months,
            "polygons": len(staged.location_keys), "unit": source.symbol,
            "repo_snapshot": session.snapshot_id, "weights_snapshot": weights_snapshot,
            "layer_snapshot": layer_snapshot, "seconds": seconds}  # fmt: skip


def _on_grid(candidates: list[dict], grid_name: str, layer: str) -> dict:
    """The layer's weights dataset on the repo's grid, of those the run may use."""
    for weights in candidates:
        if weights["grid_name"] == grid_name:
            return weights
    raise LoadFailed(
        [f"{layer} has no weights on grid {grid_name}: build them with a weights run"]
    )


def _current(
    catalog: CallerCatalog, weights: dict, layer: dict
) -> tuple[int, int | None]:
    """(the weights' snapshot, the layer's) once the weights are known to be built from
    the layer's current polygons: from its current snapshot, or with the same
    geometry_hash for every polygon they weight."""
    from teehr_core.warehouse.write import SOURCE_SNAPSHOT

    tables = catalog()
    held = tables.load_table((weights["project"], weights["name"]))
    now = tables.load_table((layer["project"], layer["name"]))
    snapshot, current = held.current_snapshot(), now.current_snapshot()
    if snapshot is None:
        raise LoadFailed([f"'{weights['ref']}' is empty: build it with a weights run"])
    layer_snapshot = current.snapshot_id if current is not None else None
    if snapshot.summary.get(SOURCE_SNAPSHOT) == str(layer_snapshot):
        return snapshot.snapshot_id, layer_snapshot
    hashes = now.scan(selected_fields=("location_key", "geometry_hash")).to_arrow()
    polygons = dict(zip(hashes["location_key"].to_pylist(),
                        hashes["geometry_hash"].to_pylist(), strict=True))  # fmt: skip
    stale: set[str] = set()
    scan = held.scan(selected_fields=("location_key", "geometry_hash"))
    for batch in scan.to_arrow_batch_reader():
        pairs = pa.Table.from_batches([batch]).group_by(
            ["location_key", "geometry_hash"]
        ).aggregate([])  # fmt: skip
        for key, value in zip(pairs["location_key"].to_pylist(),
                              pairs["geometry_hash"].to_pylist(), strict=True):  # fmt: skip
            if polygons.get(key) != value:
                stale.add(key)
    if stale:
        raise LoadFailed([
            f"{len(stale)} polygons of {layer['ref']} changed or left it since "
            f"'{weights['ref']}' was built (e.g. {sorted(stale)[:5]}): build the "
            "weights again"
        ])  # fmt: skip
    return snapshot.snapshot_id, layer_snapshot


def _utc(value: str) -> pd.Timestamp:
    """A window bound as naive UTC (naive input is UTC)."""
    t = pd.Timestamp(value)
    return t.tz_convert("UTC").tz_localize(None) if t.tzinfo else t


def _steps(steps: pd.Index, dim: str) -> tuple[str, pd.DatetimeIndex]:
    """The column the run's steps replace (a forecast's reference_time, else
    value_time) and their times."""
    if isinstance(steps, pd.MultiIndex):
        return "reference_time", pd.DatetimeIndex(steps.get_level_values(dim))
    return "value_time", pd.DatetimeIndex(steps)
