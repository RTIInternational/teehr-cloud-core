"""Building a layer's vector tiles in a job (ADR-0026).

The job reads the layer as its caller, at one snapshot, writes its features (geometry
in EPSG:4326, as layers store it, with each one's key and name) to a FlatGeobuf file, and runs
tippecanoe on it, which cuts the features into tiles per zoom, simplifying and thinning
them where a tile would be too big. The archive goes to the presigned URL the control
plane gave, so the job never holds bucket credentials. tippecanoe's options per
geometry follow VeriRace's (``verirace.warehouse.tiles``); a layer's tile settings change
its zooms, add attributes or keep every feature.
"""

import logging
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import httpx
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyogrio

from src.jobs import reads
from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.reads import Read

log = logging.getLogger(__name__)

TIPPECANOE = "tippecanoe"
#: What each feature carries: a map joins results to features by the key and shows the
#: name. A layer's other attributes stay in its table (read with `…/data`): in every
#: tile at every zoom they'd make the archive many times bigger (the USGS gages' 80
#: attributes took it from a few MB to 59).
ATTRIBUTES = ("location_key", "name")
#: The deepest zoom, unless a layer's tile settings name one, is guessed from the
#: features' spacing (``-zg``), with a floor by geometry: a few points close together
#: would otherwise get a world tile, too coarse to place them.
DEEPEST_FLOOR = {"point": 12, "line": 10, "polygon": 8}
#: Thinning by geometry: every point kept; lines and polygons thinned where a tile would
#: be too big, densest first, adding zooms rather than dropping features (unless the
#: deepest zoom is set).
THINNING = {
    "point": ["-r1", "--drop-densest-as-needed"],
    "line": ["--drop-densest-as-needed"],
    "polygon": ["--coalesce-densest-as-needed"],
}
EXTEND = "--extend-zooms-if-still-dropping"
#: A layer that keeps every feature (``keep_all``): none dropped, thinned or merged, so
#: tiles grow instead.
KEEP_ALL = ["-r1", "--no-feature-limit", "--no-tile-size-limit",
            "--no-tiny-polygon-reduction"]  # fmt: skip
#: WKB geometry types (ISO and EWKB, without Z/M): points and multipoints, lines and
#: multilines.
_POINTS, _LINES = {1, 4}, {2, 5}


def geometry_kind(geometry: pa.Array | pa.ChunkedArray) -> str:
    """``point``, ``line`` or ``polygon``: the layer's shapes (mixed: the widest), from
    each geometry's WKB header. Making shapes of them all took more memory than the
    table (rfc_zones: 0.95 GiB for 341 MiB of WKB), and that memory isn't given back."""
    if isinstance(geometry, pa.ChunkedArray):
        geometry = geometry.combine_chunks()
    head = pc.cast(pc.binary_slice(geometry, 0, 5), pa.binary(5))  # order, type
    raw = np.frombuffer(head.buffers()[1], np.uint8)
    raw = raw[head.offset * 5 : (head.offset + len(head)) * 5].reshape(-1, 5)
    code = raw[:, 1:].astype(np.uint32) << np.array([0, 8, 16, 24], np.uint32)
    little = code.sum(axis=1, dtype=np.uint32)
    big = (raw[:, 1:].astype(np.uint32) << np.array([24, 16, 8, 0], np.uint32)).sum(
        axis=1, dtype=np.uint32
    )
    types = set((np.where(raw[:, 0] == 1, little, big) & 0x0FFFFFFF) % 1000)
    if types <= _POINTS:
        return "point"
    if types <= _POINTS | _LINES:
        return "line"
    return "polygon"


def features(table: pa.Table, extra: list[str] | None = None) -> pa.Table:
    """The layer's rows with geometry, as tippecanoe takes them: each feature's key and
    name (:data:`ATTRIBUTES`), the attributes its tile settings add, and its geometry."""
    if table["geometry"].null_count:  # filtering copies the table
        table = table.filter(pc.is_valid(table["geometry"]))
    kept = [c for c in (*ATTRIBUTES, *(extra or [])) if c in table.column_names]
    return table.select([*kept, "geometry"])


def options(kind: str, settings: dict | None = None) -> list[str]:
    """tippecanoe's options for a layer of ``kind``, with its tile settings (ADR-0026):
    the zooms, shared polygon borders simplified alike (so neighbours still meet), and
    how features are thinned."""
    settings = settings or {}
    deepest, shallowest = settings.get("max_zoom"), settings.get("min_zoom")
    zooms = (
        [f"-z{deepest}"] if deepest is not None
        else ["-zg", f"--smallest-maximum-zoom-guess={DEEPEST_FLOOR[kind]}"]
    )  # fmt: skip
    if shallowest is not None:
        zooms.append(f"-Z{shallowest}")
    borders = ["--detect-shared-borders"] if kind == "polygon" else []
    if settings.get("keep_all"):
        return [*zooms, *borders, *KEEP_ALL]
    extend = [EXTEND] if deepest is None else []
    return [*zooms, *borders, *THINNING[kind], *extend]


def tippecanoe(
    source: Path, out: Path, layer: str, kind: str, settings: dict | None = None
) -> None:
    """Run tippecanoe on a FlatGeobuf file, writing a PMTiles archive."""
    if shutil.which(TIPPECANOE) is None:
        raise LoadFailed([f"'{TIPPECANOE}' isn't installed: it builds vector tiles"])
    command = [TIPPECANOE, "--quiet", "--force", "--layer", layer,
               "--output", str(out), *options(kind, settings), str(source)]  # fmt: skip
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise LoadFailed([f"tippecanoe failed: {done.stderr.strip()[-2000:]}"])


def build_archive(
    client: GrantClient, task: dict, layer: dict, upload_url: str
) -> dict:
    """Build ``layer``'s tiles and upload them; returns the snapshot they're of,
    their features and size."""
    started = time.perf_counter()
    wh = reads.open_warehouse(client, task)
    try:
        table = wh.read(Read(layer["project"], layer["name"], layer["columns"]))
        snapshot = wh.snapshots.get(f"{layer['project']}.{layer['name']}")
    finally:
        wh.close()
    settings = layer.get("tile_settings") or {}
    rows = features(table, settings.get("attributes"))
    if rows.num_rows == 0:
        raise LoadFailed([f"'{layer['name']}' has no geometry to tile"])
    kind, count = geometry_kind(rows["geometry"]), rows.num_rows
    log.info("read %s: %d features (%s), snapshot %s", layer["name"], count, kind,
             snapshot)  # fmt: skip
    with tempfile.TemporaryDirectory(prefix="teehr-tiles-") as tmp:
        source, out = Path(tmp) / "layer.fgb", Path(tmp) / "layer.pmtiles"
        pyogrio.write_arrow(
            rows, source, driver="FlatGeobuf", geometry_name="geometry",
            geometry_type="Unknown", crs="EPSG:4326",
        )  # fmt: skip
        # tippecanoe needs the pod's memory (2.2 GiB for rfc_zones): the file has the
        # rows now, so the table goes.
        del table, rows
        pa.default_memory_pool().release_unused()
        tippecanoe(source, out, layer["name"], kind, settings)
        size = out.stat().st_size
        log.info("built %s's tiles: %.1f MB", layer["name"], size / 1e6)
        client.put_file(upload_url, out)
    seconds = round(time.perf_counter() - started, 1)
    log.info("uploaded %s's tiles (%.1fs)", layer["name"], seconds)
    return {"snapshot_id": snapshot, "features": count, "bytes": size,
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
