"""Gridded runs (ADR-0021): a weights run starts a job on the gridded image that acts as
its caller, finds or registers the layer's weights dataset, and reports its write."""

import dataclasses

import pytest

from src.config import get_settings
from src.jobs import weights as weights_job
from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.writes import report
from src.main import app
from tests.test_datasets import ALICE
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_ingest import ALICE_NOW, grant_of
from tests.test_ingest import jobs as jobs  # noqa: F401  (fixture)
from tests.test_layers import layer, timeseries
from tests.test_uploads import staging as staging  # noqa: F401  (fixture)

RUNS = "/v1/projects/flood/gridded-runs"
REPO = "nwm31_forcing_analysis_assim_hawaii"
BODY = {"kind": "weights", "repo": REPO, "layer": "basins"}


@pytest.fixture
def gridded(jobs):  # noqa: F811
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
    return client.post(RUNS, json={**BODY, **body}, headers=ALICE_NOW)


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
    assert task["kind"] == "weights" and spec["repo"] == REPO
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
    listed = client.get(RUNS, headers=ALICE).json()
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


def test_grid_name_must_match_the_repo():
    assert weights_job._grid_name("hawaii", None) == "hawaii"
    assert weights_job._grid_name(None, "hawaii") == "hawaii"
    with pytest.raises(LoadFailed, match="differs"):
        weights_job._grid_name("hawaii", "conus")
    with pytest.raises(LoadFailed, match="no grid_name"):
        weights_job._grid_name(None, None)
