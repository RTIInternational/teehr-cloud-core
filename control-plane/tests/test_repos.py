"""Repos (ADR-0021): a project's Icechunk repos, registered like its datasets and kept
current by the commits their ingests report."""

from tests.conftest import auth
from tests.test_datasets import ALICE, BOB, ROOT, add_member
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)

REPOS = "/v1/projects/flood/repos"
# An ingest: a service account, a write member of the project (ADR-0020).
PRODUCER = auth("ingest-sa", username="service-account-ingest")
STATE = {
    "grid_name": "hawaii_grid",
    "append_dim": "time",
    "time_step": "P0DT1H0M0S",
    "variables": [
        {"name": "RAINRATE", "dims": ["time", "y", "x"], "units": "mm s-1"},
        {"name": "T2D", "dims": ["time", "y", "x"], "units": "K"},
    ],
    "first_step": "2026-12-01T00:00:00",
    "last_step": "2026-12-31T23:00:00",
}
NAME = "nwm31_forcing_analysis_assim_hawaii"


def register_repo(client, name=NAME, project="flood", headers=ALICE, **fields):
    body = {"name": name, "location": f"s3://warehouse/icechunk/{name}", **STATE,
            **fields}  # fmt: skip
    return client.post(f"/v1/projects/{project}/repos", json=body, headers=headers)


def report(client, headers=PRODUCER, **fields):
    body = {
        "mode": "upsert", "snapshot_id": "1CECHNK", "first_step": "2027-01-01T00:00:00",
        "last_step": "2027-01-01T05:00:00",
        "state": {**STATE, "last_step": "2027-01-01T05:00:00"}, **fields,
    }  # fmt: skip
    return client.post(f"{REPOS}/{NAME}/writes", json=body, headers=headers)


def test_register_and_read_a_repo(client, tables):  # noqa: F811
    resp = register_repo(client, description="NWM 3.1 forcing, Hawaii")
    assert resp.status_code == 201, resp.text
    repo = resp.json()
    assert repo["location"] == f"s3://warehouse/icechunk/{NAME}"
    assert repo["grid_name"] == "hawaii_grid" and repo["updated_at"] is None
    assert [v["name"] for v in repo["variables"]] == ["RAINRATE", "T2D"]
    assert repo["first_step"].startswith("2026-12-01T00:00:00")

    assert register_repo(client).status_code == 409
    listed = client.get(REPOS, headers=ALICE).json()
    assert [r["name"] for r in listed] == [NAME]
    assert client.get(f"{REPOS}/{NAME}", headers=ALICE).json() == repo
    assert client.get(f"{REPOS}/nope", headers=ALICE).status_code == 404


def test_registering_needs_write_and_a_whole_entry(client, tables):  # noqa: F811
    assert register_repo(client, headers=BOB).status_code in (403, 404)
    assert register_repo(client, location="warehouse/icechunk/x").status_code == 422
    assert register_repo(client, variables=[]).status_code == 422
    assert register_repo(client, last_step=None).status_code == 422
    backwards = register_repo(client, last_step="2026-11-30T00:00:00")
    assert backwards.status_code == 422
    assert register_repo(client, first_step=None, last_step=None).status_code == 201


def test_a_reported_write_keeps_the_entry_current(client, tables):  # noqa: F811
    register_repo(client)
    add_member(client, "ingest-sa", "write")
    resp = report(client)
    assert resp.status_code == 201, resp.text
    write = resp.json()
    assert write["mode"] == "upsert" and write["written_by"] == "ingest-sa"
    repo = client.get(f"{REPOS}/{NAME}", headers=ALICE).json()
    assert repo["last_step"].startswith("2027-01-01T05:00:00")
    assert repo["updated_at"] is not None

    # The same snapshot again: the recorded write, and the entry as it was.
    again = report(client, state={**STATE, "last_step": "2027-02-01T00:00:00"})
    assert again.status_code == 200 and again.json()["id"] == write["id"]
    assert client.get(f"{REPOS}/{NAME}", headers=ALICE).json() == repo

    backwards = report(client, snapshot_id="3BACK", last_step="2026-12-31T00:00:00")
    assert backwards.status_code == 422 and "before first_step" in backwards.text
    assert report(client, snapshot_id="2NEXT").status_code == 201
    writes = client.get(f"{REPOS}/{NAME}/writes", headers=ALICE).json()
    assert [w["snapshot_id"] for w in writes] == ["2NEXT", "1CECHNK"]


def test_an_earlier_commits_report_leaves_the_entry(client, tables):  # noqa: F811
    register_repo(client)
    add_member(client, "ingest-sa", "write")
    assert report(client, snapshot_id="2LATER").status_code == 201  # to 2027-01-01T05
    late = {**STATE, "last_step": "2027-01-01T02:00:00"}
    assert report(client, snapshot_id="1RETRY", state=late).status_code == 201
    repo = client.get(f"{REPOS}/{NAME}", headers=ALICE).json()
    assert repo["last_step"].startswith("2027-01-01T05:00:00")
    # An overwrite may shrink the repo.
    assert (
        report(client, snapshot_id="3OVER", mode="overwrite", state=late).status_code
        == 201
    )
    repo = client.get(f"{REPOS}/{NAME}", headers=ALICE).json()
    assert repo["last_step"].startswith("2027-01-01T02:00:00")


def test_only_producers_and_admins_report(client, tables):  # noqa: F811
    register_repo(client)
    resp = report(client, headers=ALICE)
    assert resp.status_code == 403 and "service accounts" in resp.text
    assert report(client, headers=ROOT).status_code == 201
    outsider = auth("other-sa", username="service-account-other")
    assert report(client, headers=outsider, snapshot_id="X").status_code in (403, 404)
    assert client.post(f"{REPOS}/nope/writes", json={}, headers=ROOT).status_code == 422


def test_deleting_the_entry_needs_admin(client, tables):  # noqa: F811
    register_repo(client)
    assert report(client, headers=ROOT).status_code == 201  # its writes go with it
    add_member(client, "bob", "write")
    assert client.delete(f"{REPOS}/{NAME}", headers=BOB).status_code == 403
    assert client.delete(f"{REPOS}/{NAME}", headers=ALICE).status_code == 204
    assert client.get(REPOS, headers=ALICE).json() == []
