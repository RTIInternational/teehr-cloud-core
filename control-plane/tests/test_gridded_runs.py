"""Gridded runs (ADR-0021): weights and mean areal runs start a job on the gridded image
that acts as its caller. A weights run finds or registers the layer's weights dataset;
a mean areal run writes a timeseries dataset with its layer's weights."""

import dataclasses
import pickle
import types

import pandas as pd
import pytest
from pydantic import ValidationError

from src.config import get_settings
from src.jobs import mean_areal as mean_areal_job
from src.jobs import weights as weights_job
from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.writes import report
from src.main import app
from src.routes.gridded_runs import MeanArealRunCreate
from tests.test_datasets import ALICE, ROOT
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_ingest import ALICE_NOW, grant_of
from tests.test_ingest import jobs as jobs  # noqa: F401  (fixture)
from tests.test_layers import create, layer, timeseries
from tests.test_layers import public as public  # noqa: F401  (fixture)
from tests.test_repos import register_repo
from tests.test_uploads import staging as staging  # noqa: F401  (fixture)

RUNS = "/v1/projects/flood/runs"
REPO = "nwm31_forcing_analysis_assim_hawaii"
BODY = {"kind": "weights", "repo": REPO, "layer": "basins"}
MEAN_AREAL = {
    "kind": "mean_areal", "repo": REPO, "variable": "RAINRATE", "dataset": "basin_rain",
    "start": "2026-12-01T00:00:00", "end": "2026-12-01T23:00:00",
}  # fmt: skip


@pytest.fixture
def gridded(client, tables, jobs):  # noqa: F811
    assert register_repo(client, name=REPO).status_code == 201
    settings = app.dependency_overrides[get_settings]()
    app.dependency_overrides[get_settings] = lambda: dataclasses.replace(
        settings,
        gridded_job_image="cp-gridded:test",
        xpublish_internal_url="http://xpublish-api:8000",
        gridded_storage_secret="local-s3-secrets",
        gridded_storage_endpoint="http://local-s3:9000",
    )
    return jobs


def start(client, **body):
    base = BODY if body.get("kind", "weights") == "weights" else {}
    return client.post(RUNS, json={**base, **body}, headers=ALICE_NOW)


def job_of(client, kube) -> GrantClient:
    return GrantClient("http://testserver", grant_of(kube.created[-1]), http=client)


def test_not_configured_without_the_gridded_image(client, tables, jobs):  # noqa: F811
    layer(client, name="basins")
    assert start(client).status_code == 503


def test_weights_run_acts_as_its_caller(client, tables, gridded):  # noqa: F811
    kube, _ = gridded
    layer(client, name="basins")
    resp = start(client)
    assert resp.status_code == 202, resp.text
    run = resp.json()
    assert (run["kind"], run["status"]) == ("weights", "queued")
    assert run["task"]["layer"] == "basins" and run["task"]["repo"] == REPO
    assert run["task"]["weights_method"] == "exactextract_coverage"
    # What the run didn't say comes from the repo's entry.
    assert (run["task"]["variable"], run["task"]["grid_name"]) == (
        "RAINRATE",
        "hawaii_grid",
    )

    pod = kube.created[-1]["spec"]["template"]["spec"]
    container = pod["containers"][0]
    assert container["image"] == "cp-gridded:test"
    assert pod["automountServiceAccountToken"] is False
    env = {e["name"]: e for e in container["env"]}
    assert env["XPUBLISH_INTERNAL_URL"]["value"] == "http://xpublish-api:8000"
    assert env["GRIDDED_STORAGE_ENDPOINT"]["value"] == "http://local-s3:9000"
    assert env["AWS_ACCESS_KEY_ID"]["valueFrom"]["secretKeyRef"] == {
        "name": "local-s3-secrets",
        "key": "accesskey",
    }

    job = job_of(client, kube)
    task = job.task()
    spec = task["weights"]
    assert task["kind"] == "weights"
    assert spec["repo"] == {"project": "flood", "name": REPO, "ref": REPO,
                            "location": f"s3://warehouse/icechunk/{REPO}"}  # fmt: skip
    assert spec["layer"]["ref"] == "basins" and spec["layer"]["project"] == "flood"
    assert client.get(f"{RUNS}/{run['id']}", headers=ALICE).json()["status"] == (
        "running"
    )

    # The job registers the layer's weights dataset on the grid, then finds it.
    name = weights_job._dataset(job, "flood", "basins", "hawaii_grid", spec)
    assert name == "hawaii_grid_basins_weights"
    assert weights_job._dataset(job, "flood", "basins", "hawaii_grid", spec) == name
    other = {**spec, "weights_method": "exactextract_fraction"}
    with pytest.raises(LoadFailed, match="delete it to build"):
        weights_job._dataset(job, "flood", "basins", "hawaii_grid", other)

    tables.snapshot = 9_000_000_000_000_000_001
    report(job, name, "overwrite", None, 3, tables.snapshot)
    with pytest.raises(LoadFailed, match="Not one of this job's datasets"):
        report(job, "basins", "overwrite", None, 3, tables.snapshot)
    job.finish("succeeded", result={"dataset": name, "rows": 3})

    done = client.get(f"{RUNS}/{run['id']}", headers=ALICE).json()
    assert done["status"] == "succeeded" and done["result"]["rows"] == 3
    listed = client.get(RUNS, params={"kind": "weights"}, headers=ALICE).json()
    assert [r["id"] for r in listed] == [run["id"]]
    assert client.post(f"{RUNS}/{run['id']}/cancel", headers=ALICE).status_code == 409


def test_a_run_needs_a_layer(client, tables, gridded):  # noqa: F811
    timeseries(client, "obs")
    assert start(client, layer="obs").status_code == 422
    assert start(client, layer="nowhere").status_code == 422


def test_cancel_stops_its_job(client, tables, gridded):  # noqa: F811
    kube, _ = gridded
    layer(client, name="basins")
    run = start(client).json()
    resp = client.post(f"{RUNS}/{run['id']}/cancel", headers=ALICE)
    assert resp.status_code == 200 and resp.json()["status"] == "cancelled"
    assert kube.deleted


def test_runs_lists_evaluation_runs_unless_asked(client, tables, gridded):  # noqa: F811
    """Every kind is a run; the list keeps to evaluation runs by default."""
    layer(client, name="basins")
    run = start(client).json()
    assert run["evaluation"] is None and run["results_dataset"] is None

    def listed(**params):
        resp = client.get(RUNS, params=params, headers=ALICE)
        assert resp.status_code == 200, resp.text
        return [r["id"] for r in resp.json()]

    assert listed() == [] and listed(kind="mean_areal") == []
    assert (
        listed(kind="weights") == listed(kind=["weights", "mean_areal"]) == [run["id"]]
    )
    assert client.get(RUNS, params={"kind": "nope"}, headers=ALICE).status_code == 422
    got = client.get(f"{RUNS}/{run['id']}", headers=ALICE).json()
    assert (got["kind"], got["task"]["layer"]) == ("weights", "basins")
    assert client.get(f"{RUNS}/{run['id']}/results", headers=ALICE).status_code == 404


def test_grid_name_must_match_the_repo():
    assert weights_job._grid_name("hawaii", None) == "hawaii"
    assert weights_job._grid_name(None, "hawaii") == "hawaii"
    with pytest.raises(LoadFailed, match="differs"):
        weights_job._grid_name("hawaii", "conus")
    with pytest.raises(LoadFailed, match="no grid_name"):
        weights_job._grid_name(None, None)


def test_a_window_without_a_zone_is_utc():
    body = {**MEAN_AREAL, "kind": "mean_areal"}
    run = MeanArealRunCreate(**body | {"start": "2026-12-01T00:00:00Z",
                                       "end": "2026-12-02T00:00:00"})  # fmt: skip
    assert run.end.tzinfo is not None and run.end > run.start
    offset = MeanArealRunCreate(**body | {"start": "2026-12-01T05:00:00+05:00"})
    assert offset.start == run.start and offset.start.utcoffset().total_seconds() == 0
    with pytest.raises(ValidationError, match="end is before start"):
        MeanArealRunCreate(**body | {"start": "2026-12-02T00:00:00",
                                     "end": "2026-12-01T00:00:00Z"})  # fmt: skip


def weights_dataset(client, name="hawaii_grid_basins_weights", grid_name="hawaii_grid"):
    resp = create(client, {
        "type": "weights", "name": name, "layer": "basins", "grid_name": grid_name,
        "weights_method": "exactextract_coverage",
    })  # fmt: skip
    assert resp.status_code == 201, resp.text


def test_mean_areal_run_uses_its_layers_weights(client, tables, gridded):  # noqa: F811
    kube, _ = gridded
    layer(client, name="basins")
    timeseries(client, "basin_rain", location_layer="basins")
    resp = start(client, **MEAN_AREAL)
    assert resp.status_code == 422 and "build them with a weights run" in resp.text
    weights_dataset(client)
    assert start(client, **MEAN_AREAL, grid_name="conus_grid").status_code == 422

    resp = start(client, **MEAN_AREAL)
    assert resp.status_code == 202, resp.text
    run = resp.json()
    assert (run["kind"], run["status"]) == ("mean_areal", "queued")
    assert run["task"]["layer"] == "basins"
    assert run["task"]["weights"] == ["hawaii_grid_basins_weights"]
    manifest = kube.created[-1]
    assert manifest["metadata"]["generateName"].startswith("mean-areal-")
    assert manifest["spec"]["template"]["spec"]["containers"][0]["image"] == (
        "cp-gridded:test"
    )

    job = job_of(client, kube)
    spec = job.task()["mean_areal"]
    assert spec["dataset"] == "basin_rain" and spec["start"] == "2026-12-01T00:00:00Z"
    assert spec["weights"] == [{
        "project": "flood", "name": "hawaii_grid_basins_weights",
        "ref": "hawaii_grid_basins_weights", "layer": "basins",
        "grid_name": "hawaii_grid",
    }]  # fmt: skip
    tables.snapshot = 9_000_000_000_000_000_002
    report(job, "basin_rain", "overwrite", None, 24, tables.snapshot)
    with pytest.raises(LoadFailed, match="Not one of this job's datasets"):
        report(job, "hawaii_grid_basins_weights", "overwrite", None, 3, tables.snapshot)


def test_a_mean_areal_dataset_keeps_its_first_source(client, tables, gridded):  # noqa: F811
    layer(client, name="basins")
    timeseries(client, "basin_rain", location_layer="basins")
    weights_dataset(client)
    dataset = "/v1/projects/flood/datasets/basin_rain"
    assert client.get(dataset, headers=ALICE).json()["mean_areal"] is None
    assert start(client, **MEAN_AREAL).status_code == 202
    source = {"repo": REPO, "variable": "RAINRATE", "grid_name": "hawaii_grid"}
    assert client.get(dataset, headers=ALICE).json()["mean_areal"] == source
    assert start(client, **MEAN_AREAL).status_code == 202

    # Another repo on the same grid, or another variable, needs another dataset.
    assert register_repo(
        client, name="nwm31_forcing_short_range_hawaii"
    ).status_code == (201)
    for other in ({"repo": "nwm31_forcing_short_range_hawaii"}, {"variable": "T2D"}):
        resp = start(client, **{**MEAN_AREAL, **other})
        assert resp.status_code == 422 and "holds RAINRATE of" in resp.text
    assert client.get(dataset, headers=ALICE).json()["mean_areal"] == source


def test_mean_areal_needs_a_timeseries_on_a_layer(client, tables, gridded):  # noqa: F811
    layer(client, name="basins")
    weights_dataset(client)
    assert start(client, **MEAN_AREAL).status_code == 422
    timeseries(client, "basin_rain")
    assert start(client, **MEAN_AREAL).status_code == 422
    assert start(client, **{**MEAN_AREAL, "dataset": "basins"}).status_code == 422
    backwards = {**MEAN_AREAL, "start": "2026-12-02T00:00:00"}
    assert start(client, **backwards).status_code == 422


def test_a_job_refuses_a_repo_served_from_elsewhere(monkeypatch):
    from src.jobs import repos as repos_job

    monkeypatch.setenv("XPUBLISH_INTERNAL_URL", "http://xpublish")
    served = {"repos": ["nwm31"], "bucket": "warehouse", "prefix": "icechunk"}
    monkeypatch.setattr(repos_job, "_ask", lambda *args: served)
    client = types.SimpleNamespace(base_url="http://cp", grant="g")
    entry = {"project": "flood", "name": "nwm31", "ref": "nwm31",
             "location": "s3://other/icechunk/nwm31"}  # fmt: skip
    with pytest.raises(LoadFailed, match="registered at s3://other/icechunk/nwm31"):
        repos_job.open_repo(client, {"project": "flood"}, entry)


def test_mean_areal_helpers():
    weights = [{"grid_name": "hawaii_grid", "ref": "w"}]
    assert mean_areal_job._on_grid(weights, "hawaii_grid", "basins")["ref"] == "w"
    with pytest.raises(LoadFailed, match="no weights on grid conus"):
        mean_areal_job._on_grid(weights, "conus", "basins")
    assert mean_areal_job._utc("2026-12-01T05:00:00-05:00") == pd.Timestamp(
        "2026-12-01T10:00:00"
    )
    assert mean_areal_job._utc("2026-12-01T05:00:00") == pd.Timestamp(
        "2026-12-01T05:00"
    )
    cycles = pd.MultiIndex.from_product(
        [pd.to_datetime(["2026-12-01T00", "2026-12-01T06"]), [1, 2]],
        names=["reference_time", "lead_time"],
    )
    column, times = mean_areal_job._steps(cycles, "reference_time")
    assert column == "reference_time" and times.max() == pd.Timestamp("2026-12-01T06")
    assert mean_areal_job._steps(pd.DatetimeIndex(["2026-12-01"]), "time")[0] == (
        "value_time"
    )


def test_forecast_windows_follow_the_datasets_period():
    hourly = {1: 1, 2: 1, 3: 1}
    hour_ending = {"name": "hour_ending", "form": "duration", "length": "PT1H",
                   "value_time_at": "end"}  # fmt: skip
    absolute = {"name": "window", "form": "absolute", "length": None,
                "value_time_at": None}  # fmt: skip
    stored = mean_areal_job._stored_windows
    assert stored(hourly, hour_ending, "rain") is None
    assert stored(None, hour_ending, "rain") is None
    assert stored(hourly, absolute, "rain") == hourly
    with pytest.raises(LoadFailed, match=r"cover \[3, 6\] h windows"):
        stored({3: 3, 6: 6}, hour_ending, "rain")
    with pytest.raises(LoadFailed, match="cover"):
        stored(hourly, {**hour_ending, "value_time_at": "start"}, "rain")
    with pytest.raises(LoadFailed, match="absolute"):
        stored(None, absolute, "rain")


def test_caller_catalog_pickles_without_its_client():
    from src.jobs.reads import CallerCatalog, CatalogAccess

    catalog = CallerCatalog(CatalogAccess("http://p", "w", "r"), "http://cp", "grant")
    catalog._client = GrantClient("http://cp", "grant")
    copy = pickle.loads(pickle.dumps(catalog))
    assert copy._client is None and copy._catalog is None
    assert (copy.base_url, copy.grant, copy.access) == (
        "http://cp",
        "grant",
        catalog.access,
    )


def test_mean_areal_segments_fan_out_on_the_jobs_queue(client, tables, gridded):  # noqa: F811
    from teehr_icechunk.segments import Segment

    kube, _ = gridded
    settings = app.dependency_overrides[get_settings]()
    app.dependency_overrides[get_settings] = lambda: dataclasses.replace(
        settings, run_max_pods=4, run_shards_per_pod=1
    )
    layer(client, name="basins")
    timeseries(client, "basin_rain", location_layer="basins")
    weights_dataset(client)
    assert start(client, **MEAN_AREAL).status_code == 202
    job = job_of(client, kube)
    hours = pd.date_range("2026-12-01", periods=6, freq="2h")
    segments = [Segment(hours[i], hours[i + 1]) for i in (0, 2, 4)]

    class Work:  # a ZonalWork's part the queue uses; segment 1 fails its first try
        outputs = types.SimpleNamespace(attempt=0)
        tried: list = []

        def __call__(self, segment):
            self.tried.append((segments.index(segment), self.outputs.attempt))
            if self.tried[-1] == (1, 1):
                raise RuntimeError("pod died")
            return types.SimpleNamespace(rows=3)

    done = []
    results = mean_areal_job.SegmentQueue(job, {"repo_snapshot": "S"}).run(
        Work(), segments, done.append
    )
    assert kube.scaled[-1][1] == 3  # a pod a segment
    assert job._grant("GET", "shards/plan").json()["plan"] == {"repo_snapshot": "S"}
    assert {(segments.index(r.segment), r.attempt, r.error) for r in results} == {
        (0, 1, None), (1, 2, None), (2, 1, None)
    }  # fmt: skip
    assert done == results
    assert (1, 1) in Work.tried and (1, 2) in Work.tried


def test_a_one_segment_run_skips_the_queue():
    from teehr_icechunk.segments import Segment

    segment = Segment(pd.Timestamp("2026-12-01"), pd.Timestamp("2026-12-01"))
    ran = []

    class Work:
        outputs = types.SimpleNamespace(attempt=0)

        def __call__(self, s):
            ran.append(s)

    queue = mean_areal_job.SegmentQueue(GrantClient("http://unused", "g"), {})
    [result] = queue.run(Work(), [segment])
    assert ran == [segment] and result.attempt == 0 and result.error is None


def test_a_run_is_checked_against_its_repos_entry(client, tables, gridded):  # noqa: F811
    layer(client, name="basins")
    timeseries(client, "basin_rain", location_layer="basins")
    weights_dataset(client)

    def refused(**fields):
        resp = start(client, **{**MEAN_AREAL, **fields})
        assert resp.status_code == 422, resp.text
        return resp.json()["detail"]

    assert "not a registered repo" in refused(repo="nwm31_forcing_short_range")
    assert "no variable 'SNOW'" in refused(variable="SNOW")
    assert "differs" in refused(grid_name="conus_grid")
    late = refused(start="2027-06-01T00:00:00", end="2027-06-02T00:00:00")
    assert "no steps written in the window" in late and "2026-12-31T23:00Z" in late
    assert start(client, kind="weights", variable="SNOW").status_code == 422


def test_a_public_repo_is_public_name(client, public, gridded):  # noqa: F811
    resp = register_repo(client, name="aorc", project="public", headers=ROOT)
    assert resp.status_code == 201, resp.text
    layer(client, name="basins")
    resp = start(client, repo="public.aorc")
    assert resp.status_code == 202, resp.text
    assert resp.json()["task"]["repo"] == "public.aorc"
    spec = job_of(client, gridded[0]).task()["weights"]
    assert spec["repo"] == {"project": "public", "name": "aorc", "ref": "public.aorc",
                            "location": "s3://warehouse/icechunk/aorc"}  # fmt: skip
    assert start(client, repo="aorc").status_code == 422
