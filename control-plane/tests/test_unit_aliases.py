"""Unit aliases (ADR-0005): CF/UDUNITS and common spellings are accepted wherever a
unit is given, and stored and returned as the unit's UCUM symbol."""

import pytest

from tests.test_datasets import ALICE, ROOT
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_timeseries import ROWS, register, write, written_values
from tests.test_units_on_reads import read
from tests.test_runs_plan import datasets as datasets  # noqa: F401  (fixture)
from tests.test_units_on_reads import stored as stored  # noqa: F401  (fixture)

CFS = 0.028316846592


def units(client) -> dict[str, dict]:
    return {
        u["symbol"]: u for u in client.get("/v1/domains/units", headers=ALICE).json()
    }


def test_public_units_carry_their_aliases(client):
    seeded = units(client)
    assert seeded["[cft_i]/s"]["aliases"] == ["ft3 s-1", "ft^3/s", "ft3/s", "cfs"]
    assert "degC" in seeded["Cel"]["aliases"] and "°F" in seeded["[degF]"]["aliases"]
    assert seeded["K"]["aliases"] == []  # spelled the same in CF


@pytest.mark.parametrize("alias", ["cfs", "ft3 s-1", "ft^3/s"])
def test_a_write_in_an_alias_converts_and_records_the_symbol(client, tables, alias):  # noqa: F811
    register(client)  # streamflow, stored in m3/s
    resp = write(client, ROWS, unit=alias)
    assert resp.status_code == 201, resp.text
    assert resp.json()["unit"] == "[cft_i]/s"
    assert written_values(tables) == pytest.approx([1.5 * CFS, 2.5 * CFS])


def test_a_read_in_an_alias_says_the_symbol(client, stored):  # noqa: F811
    resp = read(client, unit="ft3 s-1")
    assert resp.status_code == 200, resp.text
    assert resp.headers["X-Unit"] == "[cft_i]/s" and resp.json()["unit"] == "[cft_i]/s"
    assert [r["value"] for r in resp.json()["rows"]][:2] == pytest.approx([10.0, 20.0])


def test_a_dataset_registered_with_an_alias_stores_the_symbol(client, tables):  # noqa: F811
    resp = register(
        client, unit="m3 s-1"
    )  # streamflow's canonical unit, spelled CF's way
    assert resp.status_code == 201, resp.text
    assert resp.json()["timeseries"]["unit"] == "m3/s"
    assert (
        register(client, name="other", unit="cfs").status_code == 422
    )  # not canonical


def test_a_variable_with_an_alias_stores_the_symbol(client, tables):  # noqa: F811
    resp = client.post(
        "/v1/domains/variables",
        json={"project": "flood", "name": "snow_depth", "canonical_unit": "feet"},
        headers=ALICE,
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["canonical_unit"] == "[ft_i]"


def test_a_unit_added_with_aliases(client, tables):  # noqa: F811
    unit = {"project": "flood", "symbol": "[gal_us]/min", "dimension": "volume_flow",
            "to_si": 0.003785411784 / 60, "aliases": ["gpm", "gal min-1"]}  # fmt: skip
    resp = client.post("/v1/domains/units", json=unit, headers=ALICE)
    assert resp.status_code == 201, resp.text
    assert resp.json()["aliases"] == ["gpm", "gal min-1"]
    register(client)
    assert write(client, ROWS, unit="gpm").json()["unit"] == "[gal_us]/min"


@pytest.mark.parametrize(
    "body, code",
    [
        ({"symbol": "[gal_us]/min", "aliases": ["cfs"]}, 409),  # a public alias
        ({"symbol": "cms", "aliases": []}, 409),  # its symbol is a public alias
        ({"symbol": "[gal_us]/min", "aliases": ["gpm", "gpm"]}, 422),
        ({"symbol": "[gal_us]/min", "aliases": ["[gal_us]/min"]}, 422),
        ({"symbol": "[gal_us]/min", "aliases": [" gpm"]}, 422),  # padded
    ],
)
def test_aliases_that_clash_are_refused(client, tables, body, code):  # noqa: F811
    unit = {"project": "flood", "dimension": "volume_flow", "to_si": 1.0, **body}
    resp = client.post("/v1/domains/units", json=unit, headers=ALICE)
    assert resp.status_code == code, resp.text


def test_a_public_unit_can_be_added_with_aliases(client):
    unit = {"symbol": "[acr_us]", "dimension": "area", "to_si": 4046.873,
            "aliases": ["acre", "acres"]}  # fmt: skip
    resp = client.post("/v1/domains/units", json=unit, headers=ROOT)
    assert resp.status_code == 201 and resp.json()["aliases"] == ["acre", "acres"]
    assert units(client)["[acr_us]"]["aliases"] == ["acre", "acres"]


def test_a_spec_may_name_units_by_alias(client, datasets):  # noqa: F811
    from tests.test_runs_plan import URL, spec

    body = spec(output={"unit": "cfs"})
    body["aggregate"][0]["metrics"][-1]["threshold"]["unit"] = "ft3 s-1"
    resp = client.post(URL, json=body, headers=ALICE)
    assert resp.status_code == 200, resp.text
    plan = resp.json()
    assert plan["unit"] == "[cft_i]/s"
    assert plan["inputs"][0]["conversion"]["scale"] == pytest.approx(1 / CFS)
