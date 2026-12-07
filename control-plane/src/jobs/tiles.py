"""Building a layer's vector tiles in a job (ADR-0026).

The job reads the layer as its caller, at one snapshot, writes its features (geometry
in EPSG:4326, as layers store it, and every attribute) to a FlatGeobuf file, and runs
tippecanoe on it, which cuts the features into tiles per zoom, simplifying and thinning
them where a tile would be too big. The archive goes to the presigned URL the control
plane gave, so the job never holds bucket credentials. tippecanoe's options per
geometry follow VeriRace's (``verirace.warehouse.tiles``).
"""

import logging
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyogrio
import shapely

from src.dataset_types import BBOX
from src.jobs import run as runs
from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.reads import Read

log = logging.getLogger(__name__)

TIPPECANOE = "tippecanoe"
#: Attribute types written as they are; others (dates, times, lists) become text.
_PLAIN = (pa.types.is_string, pa.types.is_large_string, pa.types.is_boolean,
          pa.types.is_integer, pa.types.is_floating)  # fmt: skip
#: tippecanoe options by geometry: every point kept; lines and polygons thinned where a
#: tile would be too big, densest first, adding zooms rather than dropping features;
#: shared polygon borders simplified alike, so neighbours still meet. The deepest zoom
#: is guessed from the features' spacing (``-zg``), with a floor: a few points close
#: together would otherwise get a world tile, too coarse to place them.
OPTIONS = {
    "point": ["--smallest-maximum-zoom-guess=12", "-r1", "--drop-densest-as-needed",
              "--extend-zooms-if-still-dropping"],
    "line": ["--smallest-maximum-zoom-guess=10", "--drop-densest-as-needed",
             "--extend-zooms-if-still-dropping"],
    "polygon": ["--smallest-maximum-zoom-guess=8", "--detect-shared-borders",
                "--coalesce-densest-as-needed", "--extend-zooms-if-still-dropping"],
}  # fmt: skip
#: Shapely's type ids: points and multipoints, lines and multilines.
_POINTS, _LINES = {0, 4}, {1, 2, 5}


def geometry_kind(geometry: pa.Array) -> str:
    """``point``, ``line`` or ``polygon``: the layer's shapes (mixed: the widest)."""
    types = set(
        shapely.get_type_id(shapely.from_wkb(geometry.to_numpy(False))).tolist()
    )
    if types <= _POINTS:
        return "point"
    if types <= _POINTS | _LINES:
        return "line"
    return "polygon"


def features(table: pa.Table) -> pa.Table:
    """The layer's rows with geometry, as tippecanoe takes them: the geometry and every
    attribute (not the bbox columns), attributes of other types as text."""
    table = table.filter(pc.is_valid(table["geometry"]))
    columns = {}
    for field in table.schema:
        if field.name == "geometry" or field.name in BBOX:
            continue
        plain = any(test(field.type) for test in _PLAIN)
        columns[field.name] = (
            table[field.name] if plain else pc.cast(table[field.name], pa.string())
        )
    columns["geometry"] = table["geometry"]
    return pa.table(columns)


def tippecanoe(source: Path, out: Path, layer: str, kind: str) -> None:
    """Run tippecanoe on a FlatGeobuf file, writing a PMTiles archive."""
    if shutil.which(TIPPECANOE) is None:
        raise LoadFailed([f"'{TIPPECANOE}' isn't installed: it builds vector tiles"])
    command = [TIPPECANOE, "--quiet", "--force", "-zg", "--layer", layer,
               "--output", str(out), *OPTIONS[kind], str(source)]  # fmt: skip
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise LoadFailed([f"tippecanoe failed: {done.stderr.strip()[-2000:]}"])


def build_archive(
    client: GrantClient, task: dict, layer: dict, upload_url: str
) -> dict:
    """Build ``layer``'s tiles and upload them; returns the snapshot they're of,
    their features and size."""
    started = time.perf_counter()
    wh = runs.open_warehouse(client, task)
    try:
        table = wh.read(Read(layer["project"], layer["name"], layer["columns"]))
        snapshot = wh.snapshots.get(f"{layer['project']}.{layer['name']}")
    finally:
        wh.close()
    rows = features(table)
    if rows.num_rows == 0:
        raise LoadFailed([f"'{layer['name']}' has no geometry to tile"])
    kind = geometry_kind(rows["geometry"])
    log.info("read %s: %d features (%s), snapshot %s", layer["name"], rows.num_rows,
             kind, snapshot)  # fmt: skip
    with tempfile.TemporaryDirectory(prefix="teehr-tiles-") as tmp:
        source, out = Path(tmp) / "layer.fgb", Path(tmp) / "layer.pmtiles"
        pyogrio.write_arrow(
            rows, source, driver="FlatGeobuf", geometry_name="geometry",
            geometry_type="Unknown", crs="EPSG:4326",
        )  # fmt: skip
        tippecanoe(source, out, layer["name"], kind)
        size = out.stat().st_size
        log.info("built %s's tiles: %.1f MB", layer["name"], size / 1e6)
        client.put_file(upload_url, out)
    seconds = round(time.perf_counter() - started, 1)
    log.info("uploaded %s's tiles (%.1fs)", layer["name"], seconds)
    return {"snapshot_id": snapshot, "features": rows.num_rows, "bytes": size,
            "kind": kind, "seconds": seconds}  # fmt: skip


def build_tiles(client: GrantClient, task: dict) -> dict:
    """A tiles job: build the layer its task names."""
    spec = task["tiles"]
    return build_archive(client, task, spec["layer"], spec["upload_url"])


def tiles_after_load(client: GrantClient, task: dict, dataset: str) -> dict:
    """A load that wrote a layer builds its tiles too. A failed build doesn't fail the
    load: it's recorded on the build (and here), and `PUT …/tiles` can try again.
    Returns what the load reports about them."""
    try:
        started = client.start_tiles(dataset)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 503:
            log.info("tiles aren't configured: none built for %s", dataset)
            return {"built": False, "why": "tiles aren't configured"}
        raise
    try:
        result = build_archive(client, task, started["layer"], started["upload_url"])
    except Exception as exc:  # noqa: BLE001 - the load stands without tiles
        why = str(exc)[:2000]
        log.warning("built no tiles for %s: %s", dataset, why)
        client.finish_tiles(started["id"], "failed", error=why)
        return {"built": False, "why": why}
    client.finish_tiles(started["id"], "succeeded", result=result)
    return {"built": True, "features": result["features"], "bytes": result["bytes"]}
