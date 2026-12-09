"""People's settings (``/v1/me/preferences``): US units by default, kept per person."""

from tests.conftest import auth
from tests.test_datasets import ALICE

URL = "/v1/me/preferences"
BOB = auth("bob")


def test_defaults_until_set(client):
    resp = client.get(URL, headers=ALICE)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["units"] == "us"
    assert body["unit_for"]["volume_flow"] == "[cft_i]/s"
    assert body["unit_for"]["temperature"] == "[degF]"


def test_a_choice_is_kept_for_that_person_only(client):
    resp = client.put(URL, json={"units": "metric"}, headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json()["unit_for"]["volume_flow"] == "m3/s"
    assert client.get(URL, headers=ALICE).json()["units"] == "metric"
    assert client.get(URL, headers=BOB).json()["units"] == "us"


def test_unknown_settings_and_values_are_refused(client):
    assert client.put(URL, json={"units": "imperial"}, headers=ALICE).status_code == 422
    assert client.put(URL, json={"theme": "dark"}, headers=ALICE).status_code == 422
    assert client.get(URL).status_code == 401


def test_a_systems_units_exist_and_have_labels(client):
    units = {
        u["symbol"]: u for u in client.get("/v1/domains/units", headers=ALICE).json()
    }
    for system in ("us", "metric"):
        client.put(URL, json={"units": system}, headers=ALICE)
        for dimension, symbol in (
            client.get(URL, headers=ALICE).json()["unit_for"].items()
        ):
            assert units[symbol]["dimension"] == dimension
            assert units[symbol]["label"]
    assert units["[cft_i]/s"]["label"] == "ft³/s" and units["Cel"]["label"] == "°C"
    assert units["K"]["label"] is None  # shown as its symbol
