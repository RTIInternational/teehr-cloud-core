"""Writes followed up by the project's drain (ADR-0027), on local KinD.

Makes (or reuses) a project, then:

- ``drain_sites``: a layer of a few points, written through the API;
- ``drain_obs``: a timeseries at them, written through the API in two batches;

and waits for the drain the writes started: the timeseries' inventory filled, the layer's
tiles built, both of the tables' current snapshots. Then writes once more and waits for
the inventory to follow. Settling takes ``DRAIN_SETTLE_SECONDS`` (2 minutes by default).

    ../../.venv/bin/python demo.py <project> [username]

The user (default ``user``; KinD users' password is their name) needs write access to the
project, or the right to create it. Rerunning replaces the data.
"""

import sys
import time
from datetime import UTC, datetime, timedelta

import httpx

HOST = "teehr.local.app.garden"
LAYER, OBS = "drain_sites", "drain_obs"
INVENTORY = f"{OBS}_inventory"
SITES = [(f"site-{i}", -78 + i * 0.5, 38 + i * 0.25) for i in range(5)]
WAIT = 10 * 60


def sign_in(user: str) -> str:
    resp = httpx.post(
        f"https://auth.{HOST}/realms/teehr/protocol/openid-connect/token",
        data={"grant_type": "password", "client_id": "jupyterhub",
              "client_secret": "local-jupyterhub-client-secret",
              "username": user, "password": user},
        verify=False,
    )  # fmt: skip
    resp.raise_for_status()
    return resp.json()["access_token"]


def check(resp: httpx.Response, *ok: int) -> httpx.Response:
    if resp.status_code not in (ok or (200, 201, 202, 204)):
        sys.exit(f"✗ {resp.request.method} {resp.request.url.path}: {resp.status_code} "
                 f"{resp.text[:1000]}")  # fmt: skip
    return resp


def values(start: datetime, days: int) -> list[dict]:
    return [{"series_key": key, "value": float(d),
             "value_time": (start + timedelta(days=d)).isoformat()}
            for key, _, _ in SITES for d in range(days)]  # fmt: skip


def inventory_months(api: httpx.Client) -> set[str]:
    resp = api.get(f"/datasets/{INVENTORY}/data", params={"limit": 1000})
    if resp.status_code != 200:
        return set()
    # Rows per series and month (a date), and one per series for its whole record.
    return {r["month"][:7] for r in resp.json()["rows"] if r["month"]}


def wait_for(what: str, done) -> None:
    began = time.monotonic()
    while not done():
        if time.monotonic() - began > WAIT:
            sys.exit(f"✗ {what}: not after {WAIT // 60} minutes")
        time.sleep(10)
    print(f"✓ {what} ({time.monotonic() - began:.0f}s)")


def main(project: str, user: str) -> None:
    projects = f"https://control-plane.{HOST}/v1/projects"
    token = sign_in(user)
    auth = {"Authorization": f"Bearer {token}"}
    if (
        httpx.get(f"{projects}/{project}", headers=auth, verify=False).status_code
        == 404
    ):
        check(httpx.post(projects, json={"name": project}, headers=auth, verify=False))
        print(f"✓ project {project}")
        token = sign_in(user)  # a token with the new project's role
    api = httpx.Client(base_url=f"{projects}/{project}", verify=False, timeout=120,
                       headers={"Authorization": f"Bearer {token}"})  # fmt: skip
    for name in (OBS, LAYER):  # dependents first
        api.delete(f"/datasets/{name}")

    check(api.post("/datasets", json={"type": "layer", "name": LAYER}))
    check(api.post(f"/datasets/{LAYER}/data", json=[
        {"location_key": k, "name": k, "geometry": f"POINT ({x} {y})"} for k, x, y in SITES
    ]))  # fmt: skip
    check(api.post("/datasets", json={
        "type": "timeseries", "name": OBS, "role": "observed", "variable": "streamflow",
        "unit": "m3/s", "statistic": "mean", "period": "day_starting",
        "location_layer": LAYER,
    }))  # fmt: skip
    check(api.post(f"/datasets/{OBS}_series/data",
                   json=[{"series_key": k, "location_key": k} for k, _, _ in SITES]))  # fmt: skip
    jan = datetime(2026, 1, 1, tzinfo=UTC)
    for start in (jan, jan + timedelta(days=15)):  # a write in batches: one follow-up
        check(api.post(f"/datasets/{OBS}/data", json=values(start, 15)))
    print(f"✓ wrote {LAYER} and {OBS}: waiting for the drain")

    def tiles_current() -> bool:
        build = api.get(f"/datasets/{LAYER}/tiles").json()
        return build.get("status") == "succeeded" and build.get("current") is True

    wait_for(f"{INVENTORY} filled", lambda: inventory_months(api) == {"2026-01"})
    wait_for(f"{LAYER}'s tiles built", tiles_current)

    check(
        api.post(
            f"/datasets/{OBS}/data", json=values(datetime(2026, 2, 1, tzinfo=UTC), 3)
        )
    )
    wait_for(
        f"{INVENTORY} followed a later write",
        lambda: inventory_months(api) == {"2026-01", "2026-02"},
    )
    writes = api.get(f"/datasets/{OBS}/writes").json()
    print(f"✓ {OBS}: {len(writes)} writes recorded")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "user")
