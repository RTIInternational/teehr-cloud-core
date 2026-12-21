"""Planning an evaluation spec against a project's datasets (POST .../runs/plan)."""

import pytest

from tests.test_datasets import ALICE, BOB, ROOT
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_layers import create, timeseries
from tests.test_layers import public as public  # noqa: F401  (fixture)

URL = "/v1/projects/flood/runs/plan"
CFS = "[cft_i]/s"


def crosswalk(client, name, left, right, project="flood", headers=ALICE):
    resp = create(client, {"type": "crosswalk", "name": name, "left": left,
                           "right": right}, project, headers)  # fmt: skip
    assert resp.status_code == 201, resp.text


def spec(primary="usgs_obs", secondary=("nwm_sr",), relation="usgs_nwm", **extra):
    return {
        "version": 1,
        "name": "t",
        "inputs": {
            "primary": {"dataset": primary},
            "secondary": [{"dataset": s} for s in secondary],
        },
        "pair": {"relation": relation},
        "aggregate": [
            {
                "group_by": ["primary_series_key", "secondary_dataset"],
                "metrics": [
                    "count",
                    "rmse",
                    "nse",
                    {"name": "hits", "threshold": {"value": 1000, "unit": CFS}},
                ],
            }
        ],
        **extra,
    }


@pytest.fixture
def datasets(client, tables):  # noqa: F811
    timeseries(client, "usgs_obs")
    timeseries(client, "nwm_sr", role="forecast")
    timeseries(client, "nwm_mr", role="forecast", series_table="nwm_sr_series")
    crosswalk(client, "usgs_nwm", "usgs_obs", "nwm_sr")
    return tables


def test_a_spec_plans_against_the_datasets(client, datasets):
    resp = client.post(URL, json=spec(secondary=("nwm_sr", "nwm_mr"),
                                      output={"unit": CFS}), headers=ALICE)  # fmt: skip
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["unit"] == CFS
    assert [(i["dataset"], i["side"], i["role"]) for i in body["inputs"]] == [
        ("usgs_obs", "primary", "observed"),
        ("nwm_sr", "secondary", "forecast"),
        ("nwm_mr", "secondary", "forecast"),  # shares nwm_sr's series: same crosswalk
    ]
    # Stored in m3/s, evaluated in cfs.
    assert body["inputs"][0]["unit"] == "m3/s"
    assert body["inputs"][0]["conversion"]["scale"] == pytest.approx(1 / 0.028316846592)
    assert body["relation"] == {"dataset": "usgs_nwm", "reversed": False}
    assert body["stages"] == [
        {
            "group_by": ["primary_series_key", "secondary_dataset"],
            "columns": ["count", "root_mean_square_error",
                        "nash_sutcliffe_efficiency", "hits"],
        }
    ]  # fmt: skip


def test_a_crosswalk_may_run_either_way(client, datasets):
    crosswalk(client, "nwm_usgs", "nwm_sr", "usgs_obs")
    resp = client.post(URL, json=spec(relation="nwm_usgs"), headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json()["relation"] == {"dataset": "nwm_usgs", "reversed": True}


def problems(resp):
    assert resp.status_code == 422, resp.text
    return resp.json()["errors"]


def test_the_relation_must_link_the_inputs(client, datasets):
    timeseries(client, "other_obs")
    crosswalk(client, "other_nwm", "other_obs", "nwm_sr")
    [error] = problems(client.post(URL, json=spec(relation="other_nwm"), headers=ALICE))
    assert error["loc"] == ["body", "pair", "relation"]
    assert "not the primary input's series" in error["msg"]
    [error] = problems(client.post(URL, json=spec(relation="nwm_mr"), headers=ALICE))
    assert "is a timeseries, not a crosswalk" in error["msg"]


def test_the_engine_gets_the_series_tables(client, datasets, db_url):
    """So teehr-core checks the crosswalk too, and turns it round when it runs right to
    left."""
    from sqlalchemy import select
    from sqlalchemy.orm import Session
    from teehr_core.engine import build_plan

    from src.db import make_engine
    from src.evaluations import catalog_from, manifest, parse
    from src.models import Project

    crosswalk(client, "nwm_usgs", "nwm_sr", "usgs_obs")
    with Session(make_engine(db_url)) as session:
        flood = session.scalar(select(Project).where(Project.name == "flood"))
        for relation in ("usgs_nwm", "nwm_usgs"):
            parsed = parse(spec(relation=relation))
            catalog = catalog_from(manifest(session, flood, parsed))
            xw = build_plan(parsed, catalog).relation
            assert (xw.left_series_table, xw.right_series_table) == (
                "flood.usgs_obs_series",
                "flood.nwm_sr_series",
            )
            assert catalog["usgs_obs"].series_table == "flood.usgs_obs_series"


def test_keys_pair_only_within_a_layer(client, public):
    from tests.test_layers import layer

    layer(client, "gauges")
    timeseries(client, "obs", location_layer="public.usgs_gages")
    timeseries(client, "sim", role="simulated", location_layer="gauges")
    timeseries(client, "sim2", role="simulated", location_layer="public.usgs_gages")
    on_keys = {"pair": {"on_attribute": "location_key"}}
    resp = client.post(URL, json={**spec("obs", ("sim",)), **on_keys}, headers=ALICE)
    assert resp.status_code == 200, resp.text
    [warning] = resp.json()["warnings"]
    assert "'sim' pairs with no 'obs' series" in warning and "flood.gauges" in warning
    resp = client.post(URL, json={**spec("obs", ("sim2",)), **on_keys}, headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json()["warnings"] == []


@pytest.mark.parametrize("kind", ["string", "large_string"])
def test_layers_are_named_alike_across_projects(kind):
    """A layer named from its own project (``usgs_gages`` in public) and from another
    (``public.usgs_gages``) is the same layer to the engine."""
    import pyarrow as pa

    from src.evaluations import _qualified_layers

    layers = pa.array(["usgs_gages", "public.usgs_gages", None], getattr(pa, kind)())
    series = pa.table({"series_key": ["a", "b", "c"], "location_layer": layers})
    assert _qualified_layers(series, "public")["location_layer"].to_pylist() == [
        "public.usgs_gages", "public.usgs_gages", None
    ]  # fmt: skip
    assert _qualified_layers(series, "flood")["location_layer"].to_pylist() == [
        "flood.usgs_gages", "public.usgs_gages", None
    ]  # fmt: skip


def test_every_unknown_dataset_is_reported(client, datasets):
    errors = problems(
        client.post(
            URL, json=spec(primary="nope", relation="public.gone"), headers=ALICE
        )
    )
    assert [e["msg"] for e in errors] == [
        "no dataset 'nope' in flood",
        "no dataset 'public.gone' in the public project",
    ]


def test_spec_shape_problems_point_at_the_field(client, datasets):
    bad = spec()
    bad["aggregate"][0]["metrics"] = [{"name": "hits", "threshold": {"value": 1000}}]
    errors = problems(client.post(URL, json=bad, headers=ALICE))
    assert errors[0]["loc"][:3] == ["body", "aggregate", 0]
    errors = problems(client.post(URL, json={**spec(), "version": 2}, headers=ALICE))
    assert errors[0]["loc"] == ["body", "version"]


def test_what_the_engine_refuses_is_reported(client, datasets):
    # A forecast can't be the primary (observed) side.
    [error] = problems(client.post(URL, json=spec(primary="nwm_sr", secondary=("usgs_obs",)),
                                   headers=ALICE))  # fmt: skip
    assert error["type"] == "plan" and "role 'forecast'" in error["msg"]
    # Units must convert to the evaluation unit.
    [error] = problems(
        client.post(URL, json=spec(output={"unit": "Cel"}), headers=ALICE)
    )
    assert error["type"] == "plan" and "Cel" in error["msg"]


def test_public_datasets_are_public_name(client, public):  # noqa: F811
    resp = create(client, {"type": "timeseries", "name": "usgs", "role": "observed",
                           "variable": "streamflow", "statistic": "inst"},
                  "public", ROOT)  # fmt: skip
    assert resp.status_code == 201, resp.text
    timeseries(client, "nwm_sr", role="forecast")
    crosswalk(client, "usgs_nwm", "public.usgs", "nwm_sr")
    resp = client.post(URL, json=spec(primary="public.usgs"), headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json()["inputs"][0]["dataset"] == "public.usgs"


def test_readers_can_plan_and_strangers_cant_see_the_project(client, datasets):
    from tests.test_datasets import add_member

    assert client.post(URL, json=spec(), headers=BOB).status_code == 404
    add_member(client, "bob", "read")
    assert client.post(URL, json=spec(), headers=BOB).status_code == 200


def test_location_attributes_need_the_layer_to_have_them(client, datasets):
    from tests.test_layers import layer

    field = {"name": "state", "fn": "attribute", "attribute": "state", "of": "location"}
    body = spec(fields=[field])
    body["aggregate"][0]["group_by"].append("state")
    [error] = problems(client.post(URL, json=body, headers=ALICE))
    assert "names no location layer" in error["msg"]

    layer(client, "gauges", attributes=[{"name": "huc2", "type": "string"}])
    timeseries(client, "obs_located", location_layer="gauges")
    crosswalk(client, "located_nwm", "obs_located", "nwm_sr")
    located = spec(primary="obs_located", relation="located_nwm", fields=[field])
    located["aggregate"][0]["group_by"].append("state")
    [error] = problems(client.post(URL, json=located, headers=ALICE))
    assert "layer 'gauges' has no attribute 'state'" in error["msg"]
    field["attribute"] = "huc2"
    located["aggregate"][0]["group_by"][-1] = "state"
    resp = client.post(URL, json=located, headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json()["stages"][0]["group_by"][-1] == "state"


def derived(client, kind, name, observed="usgs_obs"):
    resp = create(client, {"type": kind, "name": name, "observed": observed})
    assert resp.status_code == 201, resp.text
    return resp.json()


def test_derived_datasets_are_registered_from_an_observed_timeseries(client, datasets):
    body = derived(client, "percentiles", "usgs_p")
    assert body["kind"] == "percentiles" and body["key_columns"] == []
    assert body["derived"]["observed"] == "usgs_obs"
    assert body["derived"]["variable"] == "streamflow"
    assert [c["name"] for c in body["columns"]] == [
        "series_key", "percentile", "value", "count", "years"
    ]  # fmt: skip
    clim = derived(client, "climatology", "usgs_clim")
    assert clim["key_columns"] == ["series_key", "day_of_year", "hour"]
    properties = datasets.layouts["usgs_clim"][1].properties
    assert properties["teehr.type"] == "climatology"
    assert properties["teehr.role"] == "auxiliary"

    resp = create(client, {"type": "naive_scale", "name": "x", "observed": "nwm_sr"})
    assert resp.status_code == 422 and "built from observations" in resp.text
    resp = create(client, {"type": "naive_scale", "name": "x", "observed": "usgs_nwm"})
    assert resp.status_code == 422 and "not a timeseries" in resp.text


def test_a_dataset_without_a_key_is_written_whole(client, datasets):
    """Percentiles have no key (builds replace them whole): a write must say
    mode=overwrite, rather than fall to append, which typed datasets refuse."""
    derived(client, "percentiles", "usgs_p")
    url = "/v1/projects/flood/datasets/usgs_p/data"
    rows = [{"series_key": "usgs-1", "percentile": 85.0, "value": 3.0,
             "count": 10, "years": 1.0}]  # fmt: skip
    resp = client.post(url, json=rows, headers=ALICE)
    assert resp.status_code == 422 and "mode=overwrite" in resp.text
    resp = client.post(url, params={"mode": "upsert"}, json=rows, headers=ALICE)
    assert resp.status_code == 422 and "mode=overwrite" in resp.text
    resp = client.post(url, params={"mode": "overwrite"}, json=rows, headers=ALICE)
    assert resp.status_code in (200, 201), resp.text


def test_specs_using_derived_datasets_plan(client, datasets):
    derived(client, "percentiles", "usgs_p")
    derived(client, "naive_scale", "usgs_ns")
    derived(client, "climatology", "usgs_clim")
    body = spec(
        secondary=("nwm_sr",),
        fields=[
            {"name": "p90", "fn": "percentile", "from": "usgs_p", "percentile": 90},
            {"name": "scale", "fn": "naive_scale", "from": "usgs_ns", "lag": "P1D"},
        ],
    )
    body["inputs"]["secondary"].append({"generate": "climatology", "from": "usgs_clim"})
    resp = client.post(URL, json=body, headers=ALICE)
    assert resp.status_code == 200, resp.text


def test_inputs_keyed_by_other_series_are_refused(client, datasets):
    """Keys are source IDs: a derived dataset built from other observations, or a
    persistence grid from another forecast's series, would pair quietly."""
    timeseries(client, "other_obs")
    timeseries(client, "nwm30_sr", role="forecast")
    derived(client, "percentiles", "other_p", observed="other_obs")
    derived(client, "climatology", "other_clim", observed="other_obs")
    field = {"name": "p90", "fn": "percentile", "from": "other_p", "percentile": 90}
    clim = {"generate": "climatology", "from": "other_clim"}
    persistence = {"generate": "persistence", "like": "nwm30_sr", "max_age": "PT2H"}
    for body in (spec(fields=[field]), _with(spec(), clim)):
        [error] = problems(client.post(URL, json=body, headers=ALICE))
        assert "built from series table flood.other_obs_series" in error["msg"]
    [error] = problems(client.post(URL, json=_with(spec(), persistence), headers=ALICE))
    assert error["loc"] == ["body", "pair", "relation"]


def _with(body, secondary):
    body["inputs"]["secondary"].append(secondary)
    return body


def test_a_derived_dataset_must_be_the_kind_a_spec_uses(client, datasets):
    derived(client, "naive_scale", "usgs_ns")
    body = spec(fields=[{"name": "p90", "fn": "percentile", "from": "usgs_ns",
                         "percentile": 90}])  # fmt: skip
    [error] = problems(client.post(URL, json=body, headers=ALICE))
    assert "'usgs_ns' is not a percentiles dataset" in error["msg"]


def test_a_plan_warns_what_a_spec_does_that_it_may_not_expect(client, datasets):
    plain = client.post(URL, json=spec(), headers=ALICE).json()
    assert plain["warnings"] == []
    body = spec()
    body["aggregate"][0]["metrics"].append("spearman_correlation")
    warned = client.post(URL, json=body, headers=ALICE)
    assert warned.status_code == 200, warned.text
    [full] = warned.json()["warnings"]
    assert full.startswith("every run is full") and "spearman_correlation" in full
    assert "in shards of observed series" in full  # its groups are per series
    # Saving shows them too, in its plan.
    saved = client.put("/v1/projects/flood/evaluations/w", json=body, headers=ALICE)
    assert saved.json()["plan"]["warnings"] == [full]
