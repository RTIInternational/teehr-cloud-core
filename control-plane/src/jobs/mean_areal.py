"""Mean areal values of a layer's polygons from an Icechunk repo's grid, computed in a
job as its caller (ADR-0021).

The job reads the layer's weights on the repo's grid (refused when polygons changed
since they were built), has teehr-icechunk average the grid variable over each polygon
for every written step in the run's window, and writes the means with teehr-core's
``TimeseriesOutputs`` into a timeseries dataset keyed by the layer: one commit that
replaces the window's steps, so a rerun replaces rather than duplicates. Values are
converted from the variable's unit to the dataset's, and a forecast's windows checked
against the dataset's period (``_stored_windows``).

A run of several segments fans out (ADR-0017): pod 0 pins the repo, weights and layer
snapshots in the job's plan and queues one shard per segment; every pod, pod 0
included, rebuilds the same work and claims segments, each written as its claim's
attempt; pod 0 commits the attempts that finished them, once all are done.

teehr-icechunk is imported where it's used: only the gridded image has it.
"""

import logging
import shutil
import tempfile
import time
from dataclasses import dataclass, replace
from typing import Any

import pandas as pd
import pyarrow as pa

from src.jobs.grant import (
    GrantClient,
    LoadFailed,
    check_units,
    describe_dataset,
    response_problem,
)
from src.jobs.reads import CallerCatalog, CatalogAccess
from src.jobs.repos import open_repo
from src.jobs.shard_queue import ShardQueue, wait_for_plan
from src.jobs.weights import _grid_name
from src.jobs.writes import report

log = logging.getLogger(__name__)

#: Memory (GB) a worker process plans its reads for.
TASK_MEMORY_GB = 2.0


@dataclass
class Prepared:
    """A pod's work on the run: the same in every pod, from the plan."""

    work: Any  # teehr-icechunk's ZonalWork; None when the window has no written steps
    plan: dict
    staging: str
    polygons: int


def mean_areal(client: GrantClient, task: dict) -> dict:
    """A mean areal job's pod 0: plan, compute (with the job's other pods) and write
    the values its task names; returns what was written."""
    from teehr_icechunk import zonal
    from teehr_icechunk.mean_areal import run_mean_areal

    started = time.perf_counter()
    spec, name = task["mean_areal"], task["mean_areal"]["dataset"]
    prepared = _prepare(client, task)
    plan, work = prepared.plan, prepared.work
    try:
        if work is None:
            raise LoadFailed([f"'{spec['repo']['ref']}' has no written steps from "
                              f"{spec['start']} to {spec['end']}"])  # fmt: skip
        run_mean_areal(work, SegmentQueue(client, plan), spec["segment_steps"])
    finally:
        shutil.rmtree(prepared.staging, ignore_errors=True)
    written = work.outputs.written
    if written is None:
        raise LoadFailed(["the run wrote nothing"])
    column, times = _steps(work.written, work.dim)
    value_times = zonal.step_columns(work.written, work.dim, work.lead_windows)
    months = sorted(set(pd.DatetimeIndex(value_times["value_time"]).strftime("%Y-%m")))
    first, last = (f"{t:%Y-%m-%dT%H:%M:%S}" for t in (times.min(), times.max()))
    where = f"{column} >= '{first}' AND {column} <= '{last}'"
    weights, layer = plan["weights"], spec["layer"]
    report(client, name, "overwrite", where, written.rows, written.snapshot_id,
           months=months, unit=plan["unit"], series_added=written.series_added,
           notes=[f"{spec['variable']} of {spec['repo']['ref']} at {plan['repo_snapshot']} "
                  f"over {layer['ref']} ({weights['ref']} at "
                  f"{plan['weights_snapshot']})"])  # fmt: skip
    seconds = round(time.perf_counter() - started, 1)
    log.info("wrote %d values of %d steps to %s (snapshot %s, %.1fs)", written.rows,
             len(work.written), name, written.snapshot_id, seconds)  # fmt: skip
    return {"dataset": name, "grid_name": plan["grid_name"], "rows": written.rows,
            "steps": len(work.written), "snapshot_id": written.snapshot_id,
            "series_added": written.series_added, "months": months,
            "polygons": prepared.polygons, "unit": plan["unit"],
            "repo_snapshot": plan["repo_snapshot"],
            "weights_snapshot": plan["weights_snapshot"],
            "layer_snapshot": plan["layer_snapshot"], "seconds": seconds}  # fmt: skip


def work_segments(client: GrantClient, task: dict) -> None:
    """A mean areal job's other pods: wait for pod 0's plan, rebuild its work, and
    claim segments until the queue is settled. Pod 0 commits and reports."""
    prepared = _prepare(client, task, wait_for_plan(client))
    try:
        if prepared.work is None:
            raise LoadFailed(["the planned steps aren't in the repo's snapshot"])
        ShardQueue(client).work(_SegmentShards(prepared.work))
    finally:
        shutil.rmtree(prepared.staging, ignore_errors=True)


def _prepare(client: GrantClient, task: dict, plan: dict | None = None) -> Prepared:
    """The run's work in this pod: pod 0 (no ``plan``) reads the repo's current
    snapshot, picks the weights, checks they're current and plans; the other pods
    rebuild the same work at the plan's snapshots."""
    from teehr_core.warehouse import TimeseriesOutputs
    from teehr_icechunk import read
    from teehr_icechunk.mean_areal import stage_weights, zonal_work

    spec, project = task["mean_areal"], task["project"]
    layer, variable = spec["layer"], spec["variable"]
    repo = open_repo(client, task, spec["repo"])
    session = (repo.readonly_session(snapshot_id=plan["repo_snapshot"]) if plan
               else repo.readonly_session(branch="main"))  # fmt: skip
    time_step = read.repo_info(session.store).time_step
    grid_spec = read.read_grid_spec(session.store)
    grid = read.open_data(session.store, decode_coords="all", chunks=None)
    if variable not in grid.data_vars:
        raise LoadFailed([f"'{spec['repo']['ref']}' has no variable '{variable}'"])
    da = grid[variable]
    y_dim, x_dim = grid.attrs["spatial:dimensions"]
    catalog = CallerCatalog(
        CatalogAccess.from_task(task["catalog"]), client.base_url, client.grant
    )
    if plan is None:
        plan = _plan(client, task, catalog, session.snapshot_id,
                     _grid_name(grid_spec.grid_name, spec.get("grid_name")),
                     da.attrs.get("units"))  # fmt: skip
    rows = _weights(catalog, project, plan)
    log.info("%s on %s from %s at %s: %d weights (snapshot %s)", variable,
             plan["grid_name"], spec["repo"]["ref"], plan["repo_snapshot"], rows.num_rows,
             plan["weights_snapshot"])  # fmt: skip
    staging = tempfile.mkdtemp(prefix="mean-areal-")
    staged = stage_weights(da, rows, staging, y_dim)
    outputs = TimeseriesOutputs(
        catalog, project, spec["dataset"],
        run_id=task["job"].replace("-", ""), producer=f"job:{task['job']}",
        keys=[str(k) for k in staged.location_keys],
        # Steps this far apart are consecutive: the rows between are the run's to replace.
        step=pd.Timedelta(time_step).to_pytimedelta() if time_step else None,
        properties={
            "teehr.repo": spec["repo"]["ref"],
            "teehr.repo-snapshot": plan["repo_snapshot"],
            "teehr.variable": variable,
            "teehr.grid-name": plan["grid_name"],
            "teehr.layer": layer["ref"],
            "teehr.layer-snapshot": str(plan["layer_snapshot"] or ""),
            "teehr.weights": plan["weights"]["ref"],
            "teehr.weights-snapshot": str(plan["weights_snapshot"]),
            "teehr.min-coverage": str(spec["min_coverage"]),
        },
    )  # fmt: skip
    work = zonal_work(
        da, grid_spec, outputs, staging, y_dim=y_dim, x_dim=x_dim,
        start=_utc(spec["start"]), end=_utc(spec["end"]),
        scale=plan["scale"], offset=plan["offset"],
        min_coverage=spec["min_coverage"], task_memory_gb=TASK_MEMORY_GB,
    )  # fmt: skip
    if work is not None:
        windows = _stored_windows(work.lead_windows, plan["period"], spec["dataset"])
        work = replace(work, lead_windows=windows)
    return Prepared(work, plan, staging, len(staged.location_keys))


def _plan(
    client: GrantClient, task: dict, catalog: CallerCatalog, repo_snapshot: str,
    grid_name: str, units: str | None,
) -> dict:  # fmt: skip
    """What every pod needs beyond the task: the pinned snapshots, the weights on the
    repo's grid, the unit conversion (``value * scale + offset``) and the dataset's
    period."""
    spec, project = task["mean_areal"], task["project"]
    weights = _on_grid(spec["weights"], grid_name, spec["layer"]["ref"])
    ts = describe_dataset(client, project, spec["dataset"])["timeseries"]
    given = spec.get("unit") or units
    if not given:
        raise LoadFailed([f"'{spec['variable']}' has no units attribute: give unit"])
    source, target = check_units(client, project, given, ts["unit"])
    weights_snapshot, layer_snapshot = _current(catalog, weights, spec["layer"])
    return {"repo_snapshot": repo_snapshot, "grid_name": grid_name, "weights": weights,
            "weights_snapshot": weights_snapshot, "layer_snapshot": layer_snapshot,
            "unit": source.symbol, "scale": source.to_si / target.to_si,
            "offset": (source.offset - target.offset) / target.to_si,
            "period": _period(client, project, ts["period"])}  # fmt: skip


def _period(client: GrantClient, project: str, name: str) -> dict:
    """The dataset's period: a project's wins over a public one of the same name."""
    resp = client.api("GET", "/domains/periods", params={"project": project})
    if resp.status_code != 200:
        raise LoadFailed([f"periods: {response_problem(resp)}"])
    periods = sorted(resp.json(), key=lambda p: p.get("project") is not None)
    found = {p["name"]: p for p in periods}
    if name not in found:
        raise LoadFailed([f"unknown period '{name}'"])
    return {k: found[name].get(k) for k in ("name", "form", "length", "value_time_at")}


def _stored_windows(windows: dict | None, period: dict, dataset: str) -> dict | None:
    """The forecast windows to write (hours each lead covers, ending at value_time),
    or None. An ``absolute`` period stores each value's window (``period_start``,
    ``period_end``); a ``duration`` period ending at value_time stores none, so every
    lead must cover its length. Anything else is refused."""
    from teehr_core.model.periods import parse_iso_duration

    name, form = period["name"], period["form"]
    if form == "absolute":
        if windows is None:
            raise LoadFailed([f"'{dataset}' has period '{name}' (absolute), but these "
                              "values cover no windows"])  # fmt: skip
        return windows
    if windows is None:
        return None
    covered = sorted(set(windows.values()))
    if form == "duration" and period["value_time_at"] == "end":
        length = pd.Timedelta(parse_iso_duration(period["length"]))
        if [pd.Timedelta(hours=h) for h in covered] == [length]:
            return None
    raise LoadFailed([
        f"'{dataset}' has period '{name}', but its leads cover {covered} h windows "
        "ending at value_time: use a duration period of that length ending at "
        "value_time, or an absolute one"
    ])  # fmt: skip


def _weights(catalog: CallerCatalog, project: str, plan: dict) -> pa.Table:
    """The plan's weights, refused if they changed after pod 0 planned."""
    from teehr_core.warehouse import WeightsDatasets

    weights = plan["weights"]
    table = catalog().load_table((weights["project"], weights["name"]))
    current = table.current_snapshot()
    if current is None or current.snapshot_id != plan["weights_snapshot"]:
        raise LoadFailed([f"'{weights['ref']}' changed during the run"])
    store = WeightsDatasets(
        catalog, project, {(plan["grid_name"], weights["layer"]): weights["ref"]}
    )
    return store.read(plan["grid_name"], weights["layer"])


class SegmentQueue:
    """teehr-icechunk's ``Runner`` on the job's shard queue (ADR-0017): pod 0 queues
    one shard per segment, scaling the job up, then works the queue with the job's
    other pods. Each result names the attempt that finished its segment. A run of one
    segment runs in this pod, without a queue."""

    def __init__(self, client: GrantClient, plan: dict):
        self.client, self.plan = client, plan

    def run(self, work, segments, on_done=None):
        from teehr_icechunk.segments import InProcessRunner, SegmentResult

        if len(segments) == 1:
            return InProcessRunner().run(work, segments, on_done)
        queue = ShardQueue(self.client)
        queue.put(
            self.plan, [[s.start.isoformat(), s.end.isoformat()] for s in segments]
        )
        log.info("queued %d segments", len(segments))
        queue.work(_SegmentShards(work))
        summary = self.client._grant("GET", "shards").json()
        results = [SegmentResult(segments[d["index"]], attempt=d["outputs"]["attempt"])
                   for d in summary["done"]]  # fmt: skip
        results += [SegmentResult(segments[f["index"]], f["error"] or "it failed")
                    for f in summary["failed"]]  # fmt: skip
        for result in results:
            if on_done:
                on_done(result)
        return results


class _SegmentShards:
    """One segment per shard, for ``ShardQueue``: written as the claim's attempt, so a
    pod that lost its claim can't add to the files committed."""

    def __init__(self, work):
        self.work = work
        self.outputs = self  # what ShardQueue drops when a claim is lost

    def __call__(self, index: int, attempt: int, keys: list[str]) -> dict:
        from teehr_icechunk.segments import Segment

        segment = Segment(pd.Timestamp(keys[0]), pd.Timestamp(keys[1]))
        self.work.outputs.attempt = attempt
        stats = self.work(segment)
        log.info("segment %d (try %d): %d rows", index, attempt, stats.rows)
        return {"attempt": attempt, "rows": stats.rows}

    def drop(self, out: dict) -> None:
        """Nothing to do: pod 0 deletes the attempts it doesn't commit."""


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
