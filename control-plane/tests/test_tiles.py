"""Layer vector tiles (ADR-0026): building them in a job, serving them by range, and
their lifecycle with the layer's table."""

import datetime as dt
import uuid

import pyarrow as pa
import pyogrio
import pytest
import shapely
from sqlalchemy import select

from src.jobs import end
from src.jobs import tiles as tiles_job
from src.jobs.grant import GrantClient, LoadFailed
from src.main import app
from src.models import Job, JobStatus, LayerTiles
from src.staging import get_tiles
from tests.test_datasets import ALICE
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_ingest import ALICE_NOW, db, grant_of
from tests.test_ingest import jobs as jobs  # noqa: F401  (fixture)
from tests.test_layers import layer, timeseries
from tests.test_uploads import FakeStaging
from tests.test_uploads import staging as staging  # noqa: F401  (fixture)

DATASETS = "/v1/projects/flood/datasets"
SNAPSHOT = 9_000_000_000_000_000_001
ARCHIVE = b"PMTiles\x03" + bytes(range(56))  # stands in for tippecanoe's output


@pytest.fixture
def store(client, tables):  # noqa: F811
    fake = FakeStaging()
    app.dependency_overrides[get_tiles] = lambda: fake
    return fake


def rows() -> pa.Table:
    points = [shapely.Point(-77.1, 38.9), shapely.Point(-76.5, 39.2)]
    return pa.table({
        "location_key": ["usgs-01646500", "usgs-01589000"],
        "name": ["Potomac", "Patapsco"],
        "geometry": pa.array([shapely.to_wkb(p) for p in points], pa.binary()),
        "bbox_xmin": [-77.1, -76.5], "bbox_ymin": [38.9, 39.2],
        "bbox_xmax": [-77.1, -76.5], "bbox_ymax": [38.9, 39.2],
        "area_km2": [29940.0, None],
        "since": pa.array([dt.date(1930, 1, 1), None], pa.date32()),
    })  # fmt: skip


class Warehouse:
    """The layer, as the job reads it as the caller."""

    def __init__(self):
        self.snapshots: dict[str, int] = {}

    def read(self, read):
        self.snapshots[f"{read.project}.{read.name}"] = SNAPSHOT
        return rows()

    def close(self):
        pass


def run_tiles_job(client, kube, store, monkeypatch) -> dict:
    """Run the latest tiles job as its pod would, with tippecanoe stood in for."""
    monkeypatch.setattr("src.jobs.reads.open_warehouse", lambda c, t: Warehouse())

    def built(source, out, layer_name, kind, settings=None):
        assert source.stat().st_size > 0 and kind == "point"
        out.write_bytes(ARCHIVE)

    monkeypatch.setattr(tiles_job, "tippecanoe", built)
    job = GrantClient("http://testserver", grant_of(kube.created[-1]), http=client)

    def put_file(url, path):  # the presigned PUT, into the fake bucket
        key = url.split("staging.internal/", 1)[1].split("?", 1)[0]
        store.objects[key] = path.read_bytes()

    monkeypatch.setattr(job, "put_file", put_file)
    task = job.task()
    assert task["kind"] == "tiles" and task["tiles"]["layer"]["name"] == "gauges"
    result = tiles_job.build_tiles(job, task)
    job.finish("succeeded", result=result)
    return result


def test_build_serve_and_rebuild(client, tables, jobs, store, monkeypatch):  # noqa: F811
    kube, _ = jobs
    layer(client)
    url = f"{DATASETS}/gauges/tiles"
    empty = client.put(url, headers=ALICE_NOW)
    assert empty.status_code == 409 and "no rows" in empty.json()["detail"]
    assert client.get(url, headers=ALICE).status_code == 404
    assert client.get(f"{url}.pmtiles", headers=ALICE).status_code == 404

    tables.snapshot = SNAPSHOT
    started = client.put(url, headers=ALICE_NOW)
    assert started.status_code == 202, started.text
    assert started.json()["status"] == "queued" and len(kube.created) == 1
    again = client.put(url, headers=ALICE_NOW)  # one is going: that one
    assert (again.status_code, again.json()["id"]) == (202, started.json()["id"])
    assert len(kube.created) == 1

    result = run_tiles_job(client, kube, store, monkeypatch)
    assert result["features"] == 2 and result["snapshot_id"] == SNAPSHOT

    done = client.get(url, headers=ALICE).json()
    assert (done["status"], done["features"], done["current"]) == ("succeeded", 2, True)
    shown = client.get(f"{DATASETS}/gauges", headers=ALICE).json()["layer"]["tiles"]
    assert shown["snapshot_id"] == SNAPSHOT and shown["bytes"] == len(ARCHIVE)
    assert shown["kind"] == "point"
    current = client.put(url, headers=ALICE_NOW)  # current already: nothing starts
    assert current.status_code == 200 and len(kube.created) == 1
    forced = client.put(f"{url}?force=true", headers=ALICE_NOW)
    assert forced.status_code == 202 and len(kube.created) == 2
    run_tiles_job(client, kube, store, monkeypatch)

    whole = client.get(f"{url}.pmtiles", headers=ALICE)
    assert whole.status_code == 200 and whole.content == ARCHIVE
    assert whole.headers["content-type"] == "application/vnd.pmtiles"
    assert whole.headers["accept-ranges"] == "bytes"
    part = client.get(f"{url}.pmtiles", headers={**ALICE, "Range": "bytes=2-5"})
    assert part.status_code == 206 and part.content == ARCHIVE[2:6]
    assert part.headers["content-range"] == f"bytes 2-5/{len(ARCHIVE)}"
    tail = client.get(f"{url}.pmtiles", headers={**ALICE, "Range": "bytes=-4"})
    assert tail.content == ARCHIVE[-4:]
    past = client.get(f"{url}.pmtiles", headers={**ALICE, "Range": "bytes=999-"})
    assert past.status_code == 416
    cached = client.get(
        f"{url}.pmtiles", headers={**ALICE, "If-None-Match": whole.headers["etag"]}
    )
    assert cached.status_code == 304

    tables.snapshot = SNAPSHOT + 1  # the layer changed: its tiles are behind
    assert client.get(url, headers=ALICE).json()["current"] is False
    first_key = next(iter(store.objects))
    assert (
        client.put(url, headers=ALICE_NOW).status_code == 202 and len(kube.created) == 3
    )
    run_tiles_job(client, kube, store, monkeypatch)
    assert first_key in store.deleted and len(store.objects) == 1  # the old one goes

    assert client.delete(f"{DATASETS}/gauges", headers=ALICE).status_code == 204
    assert store.objects == {}


def test_a_build_whose_job_ended_doesnt_block_the_next(client, tables, jobs, store):  # noqa: F811
    """A drain's or load's pod can die mid-build, and its job end, with the build
    still `running`: the next PUT fails it and starts another."""
    kube, _ = jobs
    layer(client)
    tables.snapshot = SNAPSHOT
    url = f"{DATASETS}/gauges/tiles"
    stuck = client.put(url, headers=ALICE_NOW).json()
    with db() as s:
        job = s.scalar(select(Job).where(Job.kind == "tiles"))
        end(job, JobStatus.FAILED, "The job stopped: OOMKilled")
        s.commit()
    again = client.put(url, headers=ALICE_NOW)
    assert again.status_code == 202 and again.json()["id"] != stuck["id"]
    assert len(kube.created) == 2
    with db() as s:
        old = s.get(LayerTiles, uuid.UUID(stuck["id"]))
        assert (old.status, old.error) == ("failed", "The job stopped: OOMKilled")


def test_only_layers_have_tiles(client, tables, jobs, store):  # noqa: F811
    timeseries(client, "obs")
    resp = client.put(f"{DATASETS}/obs/tiles", headers=ALICE_NOW)
    assert resp.status_code == 422 and "only layers" in resp.json()["detail"]


def test_without_a_tiles_bucket(client, tables, jobs):  # noqa: F811
    layer(client)
    app.dependency_overrides[get_tiles] = lambda: None
    assert client.put(f"{DATASETS}/gauges/tiles", headers=ALICE_NOW).status_code == 503


def test_features_carry_their_key_and_name():
    table = rows()
    table = table.set_column(
        2, "geometry", pa.array([table["geometry"][0].as_py(), None], pa.binary())
    )
    out = tiles_job.features(table)
    assert out.num_rows == 1  # rows without geometry aren't features
    assert out.column_names == ["location_key", "name", "geometry"]


# --- tile settings ------------------------------------------------------------------

SETTINGS = {"min_zoom": 5, "max_zoom": 12, "attributes": ["area_km2"], "keep_all": True}
ATTRIBUTES = [
    {"name": "area_km2", "type": "float64"},
    {"name": "since", "type": "date"},
]


def test_a_layer_registered_with_tile_settings_builds_with_them(
    client, tables, jobs, store, monkeypatch
):  # noqa: F811
    kube, _ = jobs
    made = layer(client, attributes=ATTRIBUTES, tile_settings=SETTINGS)
    assert made["layer"]["tile_settings"] == SETTINGS
    tables.snapshot = SNAPSHOT
    assert client.put(f"{DATASETS}/gauges/tiles", headers=ALICE_NOW).status_code == 202
    monkeypatch.setattr("src.jobs.reads.open_warehouse", lambda c, t: Warehouse())
    seen = {}

    def built(source, out, layer_name, kind, settings=None):
        seen["settings"] = settings
        seen["columns"] = pyogrio.read_info(source)["fields"].tolist()
        out.write_bytes(ARCHIVE)

    monkeypatch.setattr(tiles_job, "tippecanoe", built)
    job = GrantClient("http://testserver", grant_of(kube.created[-1]), http=client)
    monkeypatch.setattr(job, "put_file", lambda url, path: None)
    task = job.task()
    assert task["tiles"]["layer"]["tile_settings"] == SETTINGS
    tiles_job.build_tiles(job, task)
    assert seen["settings"] == SETTINGS
    assert seen["columns"] == ["location_key", "name", "area_km2"]


@pytest.mark.parametrize(
    "tile_settings, why",
    [
        ({"attributes": ["nope"]}, "aren't the layer's"),
        ({"attributes": ["geometry"]}, "aren't the layer's"),
        ({"min_zoom": 9, "max_zoom": 4}, "deeper than max_zoom"),
        ({"min_zoom": 17}, "less than or equal to 16"),
    ],
)
def test_tile_settings_are_checked(client, tables, tile_settings, why):  # noqa: F811
    body = {"type": "layer", "name": "gauges", "attributes": ATTRIBUTES,
            "tile_settings": tile_settings}  # fmt: skip
    resp = client.post(DATASETS, json=body, headers=ALICE)
    assert resp.status_code == 422 and why in resp.text, resp.text


def test_a_layers_tile_settings_change(client, tables):  # noqa: F811
    layer(client, attributes=ATTRIBUTES)
    url = f"{DATASETS}/gauges"
    assert client.get(url, headers=ALICE).json()["layer"]["tile_settings"] is None
    changed = client.patch(url, json={"tile_settings": {"min_zoom": 4}}, headers=ALICE)
    assert changed.status_code == 200, changed.text
    shown = changed.json()["layer"]["tile_settings"]
    assert shown == {"min_zoom": 4, "max_zoom": None, "attributes": [],
                     "keep_all": False}  # fmt: skip
    described = client.patch(url, json={"description": "Gauges"}, headers=ALICE)
    assert described.json()["layer"]["tile_settings"]["min_zoom"] == 4  # kept
    unknown = client.patch(
        url, json={"tile_settings": {"attributes": ["nope"]}}, headers=ALICE
    )
    assert unknown.status_code == 422 and "aren't the layer's" in unknown.text
    cleared = client.patch(url, json={"tile_settings": None}, headers=ALICE)
    assert cleared.json()["layer"]["tile_settings"] is None


def test_only_layers_have_tile_settings(client, tables):  # noqa: F811
    timeseries(client, "obs")
    resp = client.patch(
        f"{DATASETS}/obs", json={"tile_settings": {"min_zoom": 4}}, headers=ALICE
    )
    assert resp.status_code == 422 and "only layers" in resp.json()["detail"]


def test_tippecanoe_options():
    def flags(kind, settings=None):
        return set(tiles_job.options(kind, settings))

    guessed = {"-zg", "--extend-zooms-if-still-dropping"}
    assert flags("point") == guessed | {
        "--smallest-maximum-zoom-guess=12",
        "-r1",
        "--drop-densest-as-needed",
    }
    assert flags("line") == guessed | {
        "--smallest-maximum-zoom-guess=10",
        "--drop-densest-as-needed",
    }
    assert flags("polygon") == guessed | {
        "--smallest-maximum-zoom-guess=8", "--detect-shared-borders",
        "--coalesce-densest-as-needed"}  # fmt: skip
    assert flags("polygon", {"min_zoom": 4}) == flags("polygon") | {"-Z4"}
    capped = flags("polygon", {"max_zoom": 10})  # a set deepest zoom isn't extended
    assert "-z10" in capped and not capped & guessed
    kept = flags("polygon", {"min_zoom": 5, "keep_all": True})
    assert "--no-tile-size-limit" in kept and "--no-tiny-polygon-reduction" in kept
    assert "--coalesce-densest-as-needed" not in kept and "-Z5" in kept


def test_features_carry_their_tile_attributes():
    out = tiles_job.features(rows(), ["area_km2", "absent"])
    assert out.column_names == ["location_key", "name", "area_km2", "geometry"]


def test_geometry_kinds():
    def wkb(*shapes):
        return pa.array([shapely.to_wkb(s) for s in shapes], pa.binary())

    point, line = shapely.Point(0, 0), shapely.LineString([(0, 0), (1, 1)])
    square = shapely.box(0, 0, 1, 1)
    assert tiles_job.geometry_kind(wkb(point, shapely.MultiPoint([(1, 1)]))) == "point"
    assert tiles_job.geometry_kind(wkb(line, point)) == "line"
    assert tiles_job.geometry_kind(wkb(square, line)) == "polygon"


def test_without_tippecanoe(tmp_path, monkeypatch):
    monkeypatch.setattr("shutil.which", lambda name: None)
    with pytest.raises(LoadFailed, match="isn't installed"):
        tiles_job.tippecanoe(tmp_path / "a.fgb", tmp_path / "a.pmtiles", "a", "point")


def test_a_token_without_the_project_role_is_refused(client, tables, jobs, store):  # noqa: F811
    layer(client)
    tables.snapshot = SNAPSHOT
    resp = client.put(f"{DATASETS}/gauges/tiles", headers=ALICE)
    assert resp.status_code == 403 and resp.json()["code"] == "token_refresh_required"


# --- built by a layer's load ----------------------------------------------------------


def stand_ins(store, monkeypatch, fail=False):
    """The job's warehouse, tippecanoe and presigned PUT, as in run_tiles_job."""
    monkeypatch.setattr("src.jobs.reads.open_warehouse", lambda c, t: Warehouse())

    def built(source, out, layer_name, kind, settings=None):
        if fail:
            raise LoadFailed(["tippecanoe failed: out of memory"])
        out.write_bytes(ARCHIVE)

    monkeypatch.setattr(tiles_job, "tippecanoe", built)

    def put_file(self, url, path):
        key = url.split("staging.internal/", 1)[1].split("?", 1)[0]
        store.objects[key] = path.read_bytes()

    monkeypatch.setattr(GrantClient, "put_file", put_file)


def load_gauges(client, staging, jobs):  # noqa: F811
    from tests.test_geo_uploads import geo_bytes, inspect, load, upload

    upload_id = upload(client, staging, "g.geojson", geo_bytes("geojson"))
    inspect(client, upload_id)
    return load(client, staging, jobs, upload_id, {"dataset": {"name": "gauges"}})


def test_a_layer_load_builds_its_tiles(
    client, tables, staging, jobs, store, monkeypatch
):  # noqa: F811
    stand_ins(store, monkeypatch)
    result, status = load_gauges(client, staging, jobs)
    assert status["status"] == "succeeded", status
    assert result["tiles"] == {"built": True, "features": 2, "bytes": len(ARCHIVE)}
    build = client.get(f"{DATASETS}/gauges/tiles", headers=ALICE).json()
    assert build["status"] == "succeeded" and build["features"] == 2
    served = client.get(f"{DATASETS}/gauges/tiles.pmtiles", headers=ALICE)
    assert served.content == ARCHIVE


def test_a_failed_build_doesnt_fail_the_load(
    client, tables, staging, jobs, store, monkeypatch
):  # noqa: F811
    stand_ins(store, monkeypatch, fail=True)
    result, status = load_gauges(client, staging, jobs)
    assert status["status"] == "succeeded", status
    assert (
        result["tiles"]["built"] is False and "out of memory" in result["tiles"]["why"]
    )
    build = client.get(f"{DATASETS}/gauges/tiles", headers=ALICE).json()
    assert build["status"] == "failed" and "out of memory" in build["error"]
    assert store.objects == {}


def test_without_tiles_a_load_says_so(client, tables, staging, jobs):  # noqa: F811
    app.dependency_overrides[get_tiles] = lambda: None
    result, status = load_gauges(client, staging, jobs)
    assert status["status"] == "succeeded"
    assert result["tiles"] == {"built": False, "why": "tiles aren't configured"}
