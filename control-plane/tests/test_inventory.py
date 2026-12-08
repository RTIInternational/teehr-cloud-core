"""Series inventories (ADR-0023): created with a system project's timeseries, made for
one registered before them, deleted with it."""

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from src.db import make_engine
from src.models import Project, ProjectStatus
from src.provisioning import ensure_system_projects
from tests.test_datasets import ALICE, ROOT
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_timeseries import register as register_flood

PUBLIC = "/v1/projects/public/datasets"


@pytest.fixture
def public(db_url):
    with Session(make_engine(db_url)) as session:
        ensure_system_projects(session)
        project = session.scalar(select(Project).where(Project.name == "public"))
        project.status = ProjectStatus.READY
        session.commit()


def register(client, name="usgs_obs", **fields):
    body = {
        "type": "timeseries",
        "name": name,
        "role": "observed",
        "variable": "streamflow",
        "statistic": "inst",
        **fields,
    }
    return client.post(PUBLIC, json=body, headers=ROOT)


def names(columns):
    return [c["name"] for c in columns]


def test_a_system_timeseries_gets_its_inventory(client, tables, public):  # noqa: F811
    resp = register(client)
    assert resp.status_code == 201, resp.text
    assert resp.json()["timeseries"]["inventory"] == "usgs_obs_inventory"
    assert [c[3] for c in tables.calls] == [
        "usgs_obs_series", "usgs_obs", "usgs_obs_inventory",
    ]  # fmt: skip
    key, layout = tables.layouts["usgs_obs_inventory"]
    assert key == [] and layout.partition is None
    assert layout.sort == ("series_key", "month")
    assert layout.properties == {
        "teehr.type": "inventory",
        "teehr.timeseries": "usgs_obs",
    }
    inventory = client.get(f"{PUBLIC}/usgs_obs_inventory", headers=ROOT).json()
    assert inventory["kind"] == "inventory"
    assert inventory["inventory"] == {"timeseries": "usgs_obs"}
    assert names(inventory["columns"]) == [
        "series_key", "month", "rows", "first_value_time", "last_value_time",
        "first_reference_time", "last_reference_time", "members",
    ]  # fmt: skip


def test_a_tenant_timeseries_has_one_too(client, tables):  # noqa: F811
    resp = register_flood(client)
    assert resp.status_code == 201, resp.text
    assert resp.json()["timeseries"]["inventory"] == "usgs_obs_inventory"
    assert ("flood", "usgs_obs_inventory") in [(c[2], c[3]) for c in tables.calls]


def test_a_failed_inventory_drops_the_new_tables(client, tables, public):  # noqa: F811
    from src.tables import TableExists

    create = tables.create_table

    def failing(token, namespace, name, *args, **kw):
        if name.endswith("_inventory"):
            raise TableExists(name)
        return create(token, namespace, name, *args, **kw)

    tables.create_table = failing
    assert register(client).status_code == 409
    dropped = [c[3] for c in tables.calls if c[0] == "drop"]
    assert dropped == ["usgs_obs", "usgs_obs_series"]
    assert client.get(f"{PUBLIC}/usgs_obs", headers=ROOT).status_code == 404


def test_ensure_makes_a_missing_inventory_once(client, tables, db_url, public):  # noqa: F811
    assert register(client).status_code == 201
    # As a timeseries registered before inventories: drop its inventory's record.
    from src.models import Dataset

    with Session(make_engine(db_url)) as session:
        record = session.scalar(
            select(Dataset).where(Dataset.name == "usgs_obs_inventory")
        )
        session.delete(record)
        ts = session.scalar(select(Dataset).where(Dataset.name == "usgs_obs"))
        ts.properties = {k: v for k, v in ts.properties.items() if k != "inventory"}
        session.commit()
    tables.tables.pop(("public", "usgs_obs_inventory"), None)
    url = f"{PUBLIC}/usgs_obs/inventory"
    made = client.put(url, headers=ROOT)
    assert made.status_code == 200, made.text
    assert made.json()["name"] == "usgs_obs_inventory"
    assert (
        client.get(f"{PUBLIC}/usgs_obs", headers=ROOT).json()["timeseries"]["inventory"]
        == "usgs_obs_inventory"
    )
    creates = len([c for c in tables.calls if c[0] == "create"])
    again = client.put(url, headers=ROOT)
    assert again.status_code == 200 and again.json() == made.json()
    assert len([c for c in tables.calls if c[0] == "create"]) == creates  # nothing new


def test_ensure_is_for_timeseries(client, tables, public):  # noqa: F811
    assert register(client).status_code == 201
    resp = client.put(f"{PUBLIC}/usgs_obs_series/inventory", headers=ROOT)
    assert resp.status_code == 422 and "isn't a timeseries" in resp.text
    assert register_flood(client).status_code == 201
    resp = client.put("/v1/projects/flood/datasets/usgs_obs/inventory", headers=ALICE)
    assert resp.status_code == 200 and resp.json()["name"] == "usgs_obs_inventory"


def test_an_inventory_goes_with_its_timeseries(client, tables, public):  # noqa: F811
    assert register(client).status_code == 201
    alone = client.delete(f"{PUBLIC}/usgs_obs_inventory", headers=ROOT)
    assert alone.status_code == 409 and "deleted with it" in alone.text
    assert client.delete(f"{PUBLIC}/usgs_obs", headers=ROOT).status_code == 204
    dropped = [c[3] for c in tables.calls if c[0] == "drop"]
    assert set(dropped) == {"usgs_obs", "usgs_obs_inventory", "usgs_obs_series"}
    assert client.get(f"{PUBLIC}/usgs_obs_inventory", headers=ROOT).status_code == 404
