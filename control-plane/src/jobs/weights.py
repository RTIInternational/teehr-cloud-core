"""A layer's coverage weights on an Icechunk repo's grid, built in a job as its caller
(ADR-0021).

The job reads the repo's grid (its geometry only) with the caller's repo credentials
(``src/jobs/repos.py``) and the layer's polygons at one snapshot, has teehr-icechunk
compute each polygon's coverage of the grid's cells (exactextract), and writes them
with teehr-core's ``WeightsDatasets`` into the layer's weights dataset on that grid,
registering it on first use. A build replaces the dataset whole, so cells and polygons
the layer no longer has go; every variable and repo on the grid shares the weights.

teehr-icechunk is imported where it's used: only the gridded image has it.
"""

import logging
import re
import time

import pyarrow as pa
import pyarrow.compute as pc

from src.jobs import reads
from src.jobs.grant import GrantClient, LoadFailed, response_problem
from src.jobs.reads import Read
from src.jobs.repos import open_repo
from src.jobs.writes import report

log = logging.getLogger(__name__)

NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,59}$")


def build_weights(client: GrantClient, task: dict) -> dict:
    """A weights job: build the weights its task names; returns what was written."""
    from teehr_core.warehouse import WeightsDatasets
    from teehr_icechunk import read, zonal
    from teehr_icechunk.weights import weights_table

    started = time.perf_counter()
    spec, project = task["weights"], task["project"]
    layer = spec["layer"]
    repo = open_repo(client, task, spec["repo"]["name"])
    session = repo.readonly_session(branch="main")
    store = session.store
    grid_name = _grid_name(read.read_grid_spec(store).grid_name, spec.get("grid_name"))
    grid = read.open_data(store, decode_coords="all", chunks=None)
    variable = spec["variable"]
    if variable not in grid.data_vars:
        raise LoadFailed([f"'{spec['repo']['ref']}' has no variable '{variable}'"])
    y_dim, x_dim = grid.attrs["spatial:dimensions"]
    log.info("grid %s from %s at %s (%s)", grid_name, spec["repo"]["ref"],
             session.snapshot_id, variable)  # fmt: skip
    # Before the coverage is computed, so a dataset it can't use fails the run early.
    name = _dataset(client, project, layer["ref"], grid_name, spec)

    wh = reads.open_warehouse(client, task)
    try:
        rows = wh.read(Read(layer["project"], layer["name"], layer["columns"]))
        layer_snapshot = wh.snapshots.get(f"{layer['project']}.{layer['name']}")
        polygons = _polygons(rows)
        if polygons.empty:
            raise LoadFailed([f"'{layer['ref']}' has no polygons"])
        log.info("%d polygons from %s at snapshot %s", len(polygons), layer["ref"],
                 layer_snapshot)  # fmt: skip
        weights = zonal.weights_for_grid(
            grid[variable], polygons, x_dim=x_dim, y_dim=y_dim,
            min_coverage=spec["min_coverage"],
        )  # fmt: skip
        writer = WeightsDatasets(
            wh.catalog, project, {(grid_name, layer["ref"]): name},
            producer=f"job:{task['job']}", layer_snapshot=layer_snapshot,
            properties={
                "teehr.repo": spec["repo"]["ref"],
                "teehr.repo-snapshot": session.snapshot_id,
                "teehr.min-coverage": str(spec["min_coverage"]),
            },
        )  # fmt: skip
        table = weights_table(weights, grid_name, layer["ref"])
        writer.write(table)
        snapshot = writer.snapshots[(grid_name, layer["ref"])]
    finally:
        wh.close()
    weighted = int(weights["location_key"].nunique())
    report(client, name, "overwrite", None, table.num_rows, snapshot,
           notes=[f"{layer['ref']} at snapshot {layer_snapshot} on {grid_name} from "
                  f"{spec['repo']['ref']} at {session.snapshot_id}"])  # fmt: skip
    seconds = round(time.perf_counter() - started, 1)
    log.info("wrote %d weights of %d polygons to %s (snapshot %s, %.1fs)",
             table.num_rows, weighted, name, snapshot, seconds)  # fmt: skip
    return {"dataset": name, "grid_name": grid_name, "rows": table.num_rows,
            "snapshot_id": snapshot, "polygons": weighted,
            "layer_polygons": len(polygons), "layer_snapshot": layer_snapshot,
            "repo_snapshot": session.snapshot_id, "seconds": seconds}  # fmt: skip


def _grid_name(stored: str | None, given: str | None) -> str:
    """The repo's grid_name, or the one given; refused if they differ (the weights
    would index the wrong cells) or neither is set."""
    if given and stored and given != stored:
        raise LoadFailed(
            [f"grid_name '{given}' differs from the repo's grid_name '{stored}'"]
        )
    name = given or stored
    if not name:
        raise LoadFailed(["the repo has no grid_name attribute: give grid_name"])
    return name


def _polygons(rows: pa.Table):
    """The layer's polygons, keyed by ``location_key`` (EPSG:4326, as layers store
    them); rows without geometry are left out."""
    import geopandas as gpd

    rows = rows.filter(pc.is_valid(rows["geometry"]))
    geometry = gpd.GeoSeries.from_wkb(
        pc.cast(rows["geometry"], pa.binary()).to_numpy(zero_copy_only=False),
        crs="EPSG:4326",
    )
    keys = rows["location_key"].to_numpy(zero_copy_only=False)
    return gpd.GeoDataFrame({"location_key": keys}, geometry=geometry)


def _dataset(
    client: GrantClient, project: str, layer: str, grid_name: str, spec: dict
) -> str:
    """The layer's weights dataset on the grid, registered (as the caller) if it has
    none. A layer has one per grid, so one with another method is refused, not
    replaced."""
    url, method = f"/projects/{project}/datasets", spec["weights_method"]
    found = client.api(
        "GET", url, params={"kind": "weights", "layer": layer, "grid_name": grid_name}
    )
    if found.is_error:
        raise LoadFailed(
            [f"finding {layer}'s weights on {grid_name}: {response_problem(found)}"]
        )
    if found.json():
        held = found.json()[0]
        if held["weights"]["weights_method"] != method:
            raise LoadFailed([
                f"'{held['name']}' holds {held['weights']['weights_method']} weights; "
                f"delete it to build {method} weights"
            ])  # fmt: skip
        return str(held["name"])
    name = spec.get("dataset") or f"{grid_name}_{layer.rpartition('.')[2]}_weights"
    if not NAME_PATTERN.match(name):
        raise LoadFailed([f"'{name}' isn't a valid dataset name: give dataset"])
    created = client.api("POST", url, json={
        "type": "weights", "name": name, "layer": layer, "grid_name": grid_name,
        "weights_method": method,
        "description": f"Coverage of {layer}'s polygons on {grid_name}",
    })  # fmt: skip
    if created.is_error:
        raise LoadFailed([f"registering {name}: {response_problem(created)}"])
    log.info("registered %s.%s", project, name)
    return name
