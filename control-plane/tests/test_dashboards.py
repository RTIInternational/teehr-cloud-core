"""Dashboard specs, saving and reading dashboards, and the runs they show (as
VeriRace's tests/unit/test_dashboards.py)."""

import re
from typing import Any

import pytest
from pydantic import ValidationError

from src.dashboard_spec import load_dashboard
from src.main import app
from tests.test_datasets import ALICE, BOB, add_member
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_ingest import db
from tests.test_ingest import jobs as jobs  # noqa: F401  (fixture)
from tests.test_provisioning_api import create
from tests.test_runs import lake as lake  # noqa: F401  (fixture)
from tests.test_runs import run_once, saved
from tests.test_runs_plan import datasets as datasets  # noqa: F401  (fixture)
from tests.test_runs_plan import spec
from tests.test_uploads import staging as staging  # noqa: F401  (fixture)

BASE = "/v1/projects/flood"
URL = f"{BASE}/dashboards/overview"


def dashboard(**kw: Any) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "title": "NWM against USGS",
        "variables": {
            "gage": {"from": {"evaluation": "e", "column": "primary_series_key"}},
            "metric": {
                "options": ["root_mean_square_error", "kling_gupta_efficiency"],
                "default": "kling_gupta_efficiency",
            },
        },
        "panels": [
            {
                "id": "by_gage",
                "type": "bar",
                "title": "$metric by gage",
                "source": {"evaluation": "e"},
                "x": "primary_series_key",
                "y": "$metric",
                "layout": {"x": 0, "y": 0, "w": 8, "h": 6},
            },
            {
                "id": "hydrograph",
                "type": "line",
                "source": {
                    "values": {
                        "primary": "usgs_obs",
                        "secondary": "nwm_sr",
                        "relation": "usgs_nwm",
                        "series": "$gage",
                        "period": "P30D",
                    }
                },
                "layout": {"x": 8, "y": 0, "w": 4, "h": 6},
            },
            {
                "id": "notes",
                "type": "text",
                "text": "# Notes",
                "layout": {"x": 0, "y": 6, "w": 12, "h": 2},
            },
        ],
    }
    return {**spec, **kw}


def _panel(**kw: Any) -> dict[str, Any]:
    return {
        "id": "p",
        "type": "table",
        "source": {"evaluation": "e"},
        "layout": {"x": 0, "y": 0, "w": 4, "h": 4},
        **kw,
    }


# --- the spec -----------------------------------------------------------------


def test_a_valid_spec_loads():
    spec = load_dashboard(dashboard())
    assert spec.evaluations() == {"e"}
    assert spec.variables["gage"].from_ is not None
    assert load_dashboard({"title": "Empty"}).panels == []


def test_a_dumped_spec_loads_again():
    spec = load_dashboard(dashboard())
    assert load_dashboard(spec.model_dump(by_alias=True, mode="json")) == spec


def test_metric_aliases_name_their_columns():
    spec = load_dashboard({"title": "T", "panels": [_panel(type="cdf", x="kge")]})
    assert spec.panels[0].x == "kling_gupta_efficiency"


def test_a_cdf_panel_loads():
    spec = load_dashboard(
        {
            "title": "T",
            "panels": [
                _panel(
                    type="cdf",
                    x="kling_gupta_efficiency",
                    over=["primary_series_key"],
                    range_slider=True,
                )
            ],
        }
    )
    assert spec.panels[0].over == ["primary_series_key"]
    assert spec.panels[0].range_slider and not spec.panels[0].range_boxes


def test_a_panel_filters_a_range():
    spec = load_dashboard(
        {
            "title": "T",
            "variables": {"floor": {"options": ["-10", "-1"]}},
            "panels": [
                _panel(
                    type="cdf",
                    x="kling_gupta_efficiency",
                    where={
                        "kling_gupta_efficiency": {"min": "$floor", "max": 1},
                        "rfc": "SERFC",
                    },
                )
            ],
        }
    )
    where = spec.panels[0].where
    assert where["rfc"] == "SERFC"
    assert where["kling_gupta_efficiency"].model_dump(exclude_defaults=True) == {
        "min": "$floor",
        "max": 1.0,
    }


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"panels": [_panel(title="$nope")]}, "undefined variables ['nope']"),
        (
            {
                "panels": [
                    _panel(),
                    _panel(layout={"x": 3, "y": 3, "w": 2, "h": 2}, id="q"),
                ]
            },
            "overlap",
        ),
        (
            {"panels": [_panel(), _panel(layout={"x": 6, "y": 0, "w": 2, "h": 2})]},
            "unique",
        ),
        ({"panels": [_panel(layout={"x": 10, "y": 0, "w": 4, "h": 2})]}, "12 columns"),
        ({"panels": [_panel(type="text", text="hi")]}, "no 'source'"),
        ({"panels": [_panel(type="stat")]}, "needs 'value'"),
        ({"panels": [_panel(select="$gage")]}, "only a map panel"),
        (
            {"panels": [_panel(type="map", select="$gage")]},
            "undefined variables ['gage']",
        ),
        ({"panels": [_panel(type="map", select="gage")]}, "pattern"),
        ({"panels": [_panel(over=["primary_series_key"])]}, "only a cdf panel"),
        (
            {"panels": [_panel(range_slider=True)]},
            "only a cdf or map panel has 'range_slider'",
        ),
        (
            {"panels": [_panel(where={"kling_gupta_efficiency": {}})]},
            "a range needs min, max or both",
        ),
        (
            {
                "panels": [
                    _panel(where={"kling_gupta_efficiency": {"min": 1, "max": -1}})
                ]
            },
            "min (1) is above max (-1)",
        ),
        (
            {"panels": [_panel(where={"kling_gupta_efficiency": {"min": "$floor"}})]},
            "undefined variables ['floor']",
        ),
        (
            {
                "panels": [
                    _panel(
                        type="cdf", source={"values": {"primary": "o", "series": "s"}}
                    )
                ]
            },
            "not values",
        ),
        ({"panels": [_panel(type="line", source=None)]}, "needs a 'source'"),
        (
            {
                "panels": [
                    _panel(
                        source={
                            "values": {"primary": "o", "series": "s", "relation": "x"}
                        }
                    )
                ]
            },
            "a primary and a secondary",
        ),
        (
            {
                "panels": [
                    _panel(
                        source={
                            "values": {
                                "primary": "o",
                                "series": "s",
                                "period": "2 weeks",
                            }
                        }
                    )
                ]
            },
            "pattern",
        ),
        (
            {
                "variables": {
                    "v": {"options": ["a"], "from": {"evaluation": "e", "column": "c"}}
                }
            },
            "exactly one",
        ),
        ({"variables": {"v": {"options": ["a"], "default": "b"}}}, "isn't among"),
        (
            {
                "variables": {
                    "gage": {
                        "from": {
                            "evaluation": "e",
                            "column": "g",
                            "where": {"r": "$rfc"},
                        }
                    },
                    "rfc": {"options": ["SERFC"]},
                }
            },
            "defined before it",
        ),
        (
            {"frozen": {"at": "2026-12-04T00:00:00Z", "bundle": "0" * 32}},
            "Extra inputs are not permitted",
        ),
    ],
)
def test_invalid_specs(change, message):
    with pytest.raises(ValidationError, match=re.escape(message)):
        load_dashboard({"title": "t", **change})


def test_the_schema_is_in_the_api_under_dashboard_names():
    components = app.openapi()["components"]["schemas"]
    spec = components["DashboardSpec"]
    assert spec["properties"]["panels"]["items"]["$ref"] == (
        "#/components/schemas/DashboardPanel"
    )
    saved_spec = components["DashboardOut"]["properties"]["spec"]
    refs = [r for alt in saved_spec["anyOf"] for r in alt.get("allOf", [])]
    assert {"$ref": "#/components/schemas/DashboardSpec"} in refs


# --- saving and reading -------------------------------------------------------


def test_save_and_read_dashboards(client, lake, jobs, tables):  # noqa: F811
    kube, _ = jobs
    missing = client.put(URL, json=dashboard(), headers=ALICE)
    assert missing.status_code == 422
    assert "'e' isn't saved" in missing.json()["errors"][0]["msg"]

    saved(client)
    check = client.post(f"{BASE}/dashboards/validate", json=dashboard(), headers=ALICE)
    assert check.json()["valid"] and "no succeeded run" in check.json()["warnings"][0]

    created = client.put(URL, json=dashboard(), headers=ALICE)
    assert created.status_code == 201, created.text
    body = created.json()
    assert (body["version"], body["title"], body["evaluations"]) == (
        1,
        "NWM against USGS",
        ["e"],
    )
    assert body["sources"] == [
        {
            "evaluation": "e",
            "evaluation_version": 1,
            "run_id": None,
            "run_version": None,
            "finished_at": None,
        }
    ]
    again = client.put(URL, json=dashboard(), headers=ALICE)
    assert (again.status_code, again.json()["version"]) == (200, 1)  # unchanged

    run_once(client, kube)
    read = client.get(URL, headers=ALICE).json()
    run_id = read["sources"][0]["run_id"]
    assert run_id and read["sources"][0]["run_version"] == 1
    assert read["spec"]["title"] == "NWM against USGS"
    checked = client.post(
        f"{BASE}/dashboards/validate", json=dashboard(), headers=ALICE
    ).json()
    # The metric variable offers KGE, which this evaluation doesn't compute.
    assert checked["warnings"] == [
        "panel 'by_gage': column 'kling_gupta_efficiency' isn't a column of 'e''s "
        f"results (run {run_id[:8]})"
    ]
    assert checked["sources"][0]["run_id"] == run_id

    pinned = dashboard()
    pinned["panels"][0]["source"]["run"] = run_id
    assert client.put(URL, json=pinned, headers=ALICE).json()["version"] == 2
    pinned["panels"][0]["source"]["run"] = "00000000-0000-0000-0000-000000000000"
    bad = client.put(URL, json=pinned, headers=ALICE)
    assert bad.status_code == 422
    assert "isn't a run of 'e'" in bad.json()["errors"][0]["msg"]
    invalid = client.post(
        f"{BASE}/dashboards/validate", json={"title": ""}, headers=ALICE
    ).json()
    assert not invalid["valid"] and invalid["errors"][0]["loc"] == ["body", "title"]

    listed = client.get(f"{BASE}/dashboards", headers=ALICE).json()
    assert [(d["name"], d["version"], "spec" in d) for d in listed] == [
        ("overview", 2, False)
    ]
    assert client.delete(URL, headers=ALICE).status_code == 204
    assert client.get(URL, headers=ALICE).status_code == 404


def test_validating_checks_columns_and_levels(client, lake, jobs, tables):  # noqa: F811
    kube, _ = jobs
    body = spec()
    body["aggregate"][0]["group_by"] = ["primary_series_key"]
    body["aggregate"][0]["rollup"] = ["secondary_dataset"]
    saved(client, body)
    check = dashboard(
        variables={
            "gage": {"from": {"evaluation": "e", "column": "primary_seires_key"}},
            "metric": {"options": ["rmse", "nse"]},
        },
        panels=[
            _panel(
                id="typo",
                columns=["primary_series_key", "rmse_typo"],
                where={"grouping": "secondary_dataset", "flow": "high"},
            ),
            _panel(
                id="level",
                where={"grouping": ["all", "lead_time_bin"]},
                sort={"$metric": "desc"},
                layout={"x": 4, "y": 0, "w": 4, "h": 4},
            ),
        ],
    )
    url = f"{BASE}/dashboards/validate"
    before = client.post(url, json=check, headers=ALICE).json()
    assert before["valid"] and before["warnings"] == [
        "evaluation 'e' has no succeeded run yet: its panels will be empty"
    ]  # nothing to check columns against yet

    run_once(client, kube)
    after = client.post(url, json=check, headers=ALICE).json()
    run_id = after["sources"][0]["run_id"][:8]
    assert after["valid"]
    assert after["warnings"] == [
        f"variable 'gage': column 'primary_seires_key' isn't a column of 'e''s results "
        f"(run {run_id})",
        f"panel 'typo': column 'rmse_typo' isn't a column of 'e''s results (run {run_id})",
        f"panel 'typo': filter column 'flow' isn't a column of 'e''s results (run {run_id})",
        "panel 'level': grouping 'lead_time_bin' isn't one of 'e''s levels "
        "(secondary_dataset, all)",
    ]


def test_readers_read_dashboards_and_writers_change_them(client, lake, jobs, tables):  # noqa: F811
    saved(client)
    assert client.put(URL, json=dashboard(), headers=ALICE).status_code == 201
    add_member(client, "bob", "read")
    assert client.get(URL, headers=BOB).status_code == 200
    assert client.put(URL, json=dashboard(title="Mine"), headers=BOB).status_code == 403
    assert client.delete(URL, headers=BOB).status_code == 403
    add_member(client, "bob", "write")
    assert client.put(URL, json=dashboard(title="Ours"), headers=BOB).status_code == 200
    ours = client.get(URL, headers=ALICE).json()
    assert (ours["updated_by"], ours["created_by"], ours["version"]) == (
        "bob",
        "alice",
        2,
    )


def test_a_dashboard_saved_before_a_breaking_change(client, lake, jobs, tables):  # noqa: F811
    """A stored spec that no longer validates doesn't break the pages around it."""
    from sqlalchemy import select

    from src.models import Dashboard

    saved(client)
    url = f"{BASE}/dashboards/old"
    assert client.put(url, json=dashboard(), headers=ALICE).status_code == 201
    with db() as session:
        d = session.scalars(select(Dashboard).where(Dashboard.name == "old")).one()
        stale = dashboard()
        stale["panels"][0]["source"]["old_option"] = 1  # e.g. a renamed key
        d.spec = stale
        session.commit()
    evaluation = client.get(f"{BASE}/evaluations/e", headers=ALICE).json()
    assert [u["name"] for u in evaluation["dashboards"]] == ["old"]
    read = client.get(url, headers=ALICE).json()
    assert read["sources"] == [] and read["evaluations"] == ["e"]
    assert client.get(f"{BASE}/dashboards", headers=ALICE).status_code == 200
    fixed = {**dashboard(), "title": "Fixed"}
    assert (
        client.put(url, json=fixed, headers=ALICE).json()["sources"][0]["evaluation"]
        == "e"
    )


def test_deleting_an_evaluation_dashboards_read(client, lake, jobs, tables):  # noqa: F811
    saved(client)
    client.put(URL, json=dashboard(), headers=ALICE)
    evaluation = f"{BASE}/evaluations/e"
    assert client.get(evaluation, headers=ALICE).json()["dashboards"] == [
        {"name": "overview", "title": "NWM against USGS"}
    ]
    refused = client.delete(evaluation, headers=ALICE)
    assert refused.status_code == 409 and refused.json()["dashboards"] == ["overview"]
    assert client.delete(f"{evaluation}?force=true", headers=ALICE).status_code == 204
    assert client.get(evaluation, headers=ALICE).status_code == 404
    # The dashboard stays, showing nothing until it's changed.
    assert client.get(URL, headers=ALICE).json()["sources"] == []


def test_deleting_a_project_deletes_its_dashboards(client, polaris):
    create(client)
    notes = {
        "title": "Notes",
        "panels": [
            {
                "id": "n",
                "type": "text",
                "text": "hi",
                "layout": {"x": 0, "y": 0, "w": 4, "h": 2},
            }
        ],
    }
    assert client.put(URL, json=notes, headers=ALICE).status_code == 201
    assert client.delete(BASE, headers=ALICE).status_code == 204
    create(client)
    assert client.get(f"{BASE}/dashboards", headers=ALICE).json() == []


# --- hydrograph values ------------------------------------------------------

VALUES = f"{BASE}/dashboards/values"


def _values(client, values, key="usgs-a", headers=ALICE, **kw):
    return client.post(
        VALUES, json={"values": values, "key": key, **kw}, headers=headers
    )


def test_a_series_and_its_matches_through_the_crosswalk(client, lake, jobs, tables):  # noqa: F811
    from tests.test_runs import OBS, SIM

    resp = _values(
        client,
        {"primary": "usgs_obs", "secondary": "nwm_sr", "relation": "usgs_nwm",
         "series": "$gage"},
    )  # fmt: skip
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["unit"], body["thinned"]) == ("m3/s", False)
    by = {}
    for r in body["rows"]:
        by.setdefault((r["dataset"], r["series_key"]), []).append(r["value"])
    assert by == {
        ("usgs_obs", "usgs-a"): OBS["usgs-a"],
        ("nwm_sr", "nwm-1"): SIM["nwm-1"],
    }
    forecast = [r for r in body["rows"] if r["dataset"] == "nwm_sr"]
    assert all(r["reference_time"] for r in forecast)


def test_values_match_only_series_keyed_alike(client, lake, jobs, tables):  # noqa: F811
    """Keys are source IDs: a crosswalk draws the same series either way round and is
    refused for other series; by key, only datasets keyed alike match."""
    import pyarrow as pa

    from tests.test_layers import timeseries
    from tests.test_runs import LINKS
    from tests.test_runs_plan import crosswalk

    crosswalk(client, "nwm_usgs", "nwm_sr", "usgs_obs")
    lake.put("nwm_usgs", pa.table({"left_key": list(LINKS.values()),
                                   "right_key": list(LINKS)}))  # fmt: skip
    timeseries(client, "nwm30_sr", role="forecast")  # the same reach IDs as nwm_sr
    for name in ("nwm30_sr", "nwm_mr"):
        lake.put(name, lake.data[("flood", "nwm_sr")])
    lake.put("nwm30_sr_series", lake.data[("flood", "nwm_sr_series")])

    def drawn(values, key="usgs-a"):
        resp = _values(client, {"series": "$gage", **values}, key=key)
        assert resp.status_code == 200, resp.text
        return {(r["dataset"], r["series_key"]) for r in resp.json()["rows"]}

    through = {"primary": "usgs_obs", "secondary": "nwm_sr"}
    forward = drawn({**through, "relation": "usgs_nwm"})
    assert ("nwm_sr", "nwm-1") in forward
    assert drawn({**through, "relation": "nwm_usgs"}) == forward
    other = {"primary": "usgs_obs", "secondary": "nwm30_sr", "relation": "usgs_nwm"}
    resp = _values(client, {"series": "$gage", **other})
    assert resp.status_code == 422 and "not the primary input's series" in resp.text
    # nwm_mr shares nwm_sr's series table; nwm30_sr has its own.
    assert drawn({"primary": "nwm_sr", "secondary": ["nwm_mr", "nwm30_sr"]},
                 key="nwm-1") == {("nwm_sr", "nwm-1"), ("nwm_mr", "nwm-1")}  # fmt: skip


def test_values_by_key_match_within_each_series_own_layer(monkeypatch):
    """With no crosswalk or attribute, a key matches within its series' own layer, as
    evaluations pair it, not only within the datasets' default layers."""
    from types import SimpleNamespace

    import pyarrow as pa

    from src import values
    from src.dashboard_spec import Values
    from src.refs import Resolved

    project = SimpleNamespace(name="flood", id=1)

    def dataset(name, columns=(), **props):
        cols = [{"name": c} for c in columns]
        return Resolved(
            project, SimpleNamespace(name=name, properties=props, columns=cols)
        )

    layered = ("series_key", "location_layer")
    tables = {
        "mixed_series": dataset("mixed_series", layered),
        "fc_series": dataset("fc_series", ("series_key",)),
    }
    own = {"mixed_series": {"a": "stations", "b": "gages"}}

    class Reader:
        def rows(self, table, columns, where, limit=None):
            key = where.split("'")[1]
            layer = own.get(table.dataset.name, {}).get(key)
            found = {"series_key": [key], "location_layer": [layer]}
            return pa.table({c: found[c] for c in columns})

    monkeypatch.setattr(values, "resolve", lambda session, project, name: tables[name])
    mixed = dataset("mixed", series_table="mixed_series", location_layer="gages")
    fc = dataset("fc", series_table="fc_series", location_layer="stations")

    def matched(key):
        v = Values(primary="mixed", secondary=["fc"], series=key)
        return values._matching(None, Reader(), v, fc, mixed, key, None)

    assert matched("a") == ["a"]  # its own layer is the forecast's
    assert matched("b") == []  # its own layer isn't


def test_values_in_another_unit_and_over_a_period(client, lake, jobs, tables):  # noqa: F811
    from tests.test_runs_plan import CFS

    resp = _values(client, {"primary": "usgs_obs", "series": "x", "period": "PT2H"},
                   unit=CFS)  # fmt: skip
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["unit"] == CFS
    # The last two hours before the latest value (T0 + 3h): three values.
    assert [round(r["value"], 3) for r in body["rows"]] == [
        round(v / 0.028316846592, 3) for v in (2.0, 3.0, 4.0)
    ]


def test_values_refused(client, lake, jobs, tables):  # noqa: F811
    missing = _values(client, {"primary": "nope", "series": "x"})
    assert missing.status_code == 404
    not_a_crosswalk = _values(
        client,
        {"primary": "usgs_obs", "secondary": "nwm_sr", "relation": "nwm_sr",
         "series": "x"},
    )  # fmt: skip
    assert not_a_crosswalk.status_code == 422
    invalid = _values(client, {"primary": "usgs_obs", "relation": "usgs_nwm",
                               "series": "x"})  # fmt: skip
    assert invalid.status_code == 422
    assert invalid.json()["errors"][0]["loc"][:2] == ["body", "values"]
    assert _values(client, {"primary": "usgs_obs", "series": "x"},
                   headers=BOB).status_code == 404  # fmt: skip


def test_long_series_keep_each_buckets_lowest_and_highest():
    from datetime import UTC, datetime, timedelta

    import pyarrow as pa

    from src.values import SCHEMA, at_most

    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    n = 10_000
    values = [float(i % 100) for i in range(n)]
    values[5_000] = 1_000.0  # a peak
    rows = pa.Table.from_arrays(
        [
            pa.array(["o"] * n),
            pa.array(["usgs-a"] * n),
            pa.nulls(n, SCHEMA.field("reference_time").type),
            pa.nulls(n, pa.string()),
            pa.array(
                [t0 + timedelta(hours=i) for i in range(n)],
                SCHEMA.field("value_time").type,
            ),  # fmt: skip
            pa.array(values),
        ],
        schema=SCHEMA,
    )
    kept, thinned = at_most(rows, 1_000)
    assert thinned and kept.num_rows <= 1_000
    assert max(kept.column("value").to_pylist()) == 1_000.0
    assert at_most(rows, n) == (rows, False)
