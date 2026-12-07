"""A polygon layer with tiles, results over it, and a map dashboard, on local KinD.

Makes (or reuses) a project and fills it with:

- ``demo_basins``: a layer of ~300 hexagonal "basins" over the Mid-Atlantic, and its
  vector tiles (``PUT …/tiles``);
- ``demo_basin_obs`` and ``demo_basin_sim``: daily streamflow at each basin for 90 days,
  their series located in the layer, the simulation biased by place;
- ``basin_skill``: an evaluation pairing them on ``location_key``, run once;
- ``basin_skill``: a dashboard with a map panel coloured by KGE. Its map draws the basins
  from the tiles (the web app reads the layer's key, name and bounds, not its geometry).

Then open https://teehr.local.app.garden/projects/<project>/dashboards/basin_skill.

    ../../.venv/bin/python demo.py <project> [username]

The user (default ``user``; KinD users' password is their name) needs write access to
the project, or the right to create it. Rerunning replaces the data and runs again.
"""

import math
import random
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx

HOST = "teehr.local.app.garden"
LAYER, OBS, SIM, SLUG = "demo_basins", "demo_basin_obs", "demo_basin_sim", "basin_skill"
START, DAYS = datetime(2026, 1, 1, tzinfo=UTC), 90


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
    if resp.status_code not in (ok or (200, 201, 202)):
        sys.exit(f"✗ {resp.request.method} {resp.request.url.path}: {resp.status_code} "
                 f"{resp.text[:1000]}")  # fmt: skip
    return resp


def hexagons() -> list[dict]:
    """Basins: a grid of hexagons, each with a key, a name and WKT."""
    r, rows = 0.25, []
    w, h = math.sqrt(3) * r, 1.5 * r
    for j, lat in enumerate(x * h + 36.5 for x in range(int(5.5 / h))):
        for i, lon in enumerate(x * w - 82 for x in range(int(8 / w))):
            lon += w / 2 if j % 2 else 0
            ring = [(lon + r * math.cos(math.radians(60 * k + 30)),
                     lat + r * math.sin(math.radians(60 * k + 30))) for k in range(7)]  # fmt: skip
            coords = ", ".join(f"{x:.4f} {y:.4f}" for x, y in ring)
            rows.append({"location_key": f"basin-{j:02d}-{i:02d}",
                         "name": f"Basin {j}-{i}", "geometry": f"POLYGON (({coords}))"})  # fmt: skip
    return rows


def values(basins: list[dict], prefix: str, biased: bool) -> list[dict]:
    """Daily flow at each basin: a seasonal curve, and for the simulation a bias and
    noise that vary by place (so skill makes a pattern on the map)."""
    rnd, out = random.Random(prefix), []
    for n, b in enumerate(basins):
        base = 20 + 15 * math.sin(n / 7)
        bias = 1 + 0.6 * math.sin(n / 11) if biased else 1
        for d in range(DAYS):
            flow = base * (1.3 + math.sin(2 * math.pi * d / DAYS))
            if biased:
                flow = flow * bias + rnd.gauss(0, 3 + 4 * abs(math.cos(n / 9)))
            out.append({"series_key": f"{prefix}-{b['location_key']}",
                        "value_time": (START + timedelta(days=d)).isoformat(),
                        "value": round(max(flow, 0.0), 3)})  # fmt: skip
    return out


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
    api = httpx.Client(
        base_url=f"{projects}/{project}",
        headers={"Authorization": f"Bearer {token}"},
        verify=False,
        timeout=120,
    )
    for name in (SIM, OBS, LAYER):  # dependents first
        api.delete(f"/evaluations/{SLUG}", params={"force": True})
        api.delete(f"/dashboards/{SLUG}")
        api.delete(f"/datasets/{name}")

    basins = hexagons()
    check(api.post("/datasets", json={"type": "layer", "name": LAYER,
                                      "description": "Hexagonal demo basins"}))  # fmt: skip
    check(api.post(f"/datasets/{LAYER}/data", json=basins))
    print(f"✓ {LAYER}: {len(basins)} basins")
    for name, role, prefix in ((OBS, "observed", "obs"), (SIM, "simulated", "sim")):
        check(api.post("/datasets", json={
            "type": "timeseries", "name": name, "role": role, "variable": "streamflow",
            "unit": "m3/s", "statistic": "mean", "period": "day_starting",
            "location_layer": LAYER,
        }))  # fmt: skip
        series = [{"series_key": f"{prefix}-{b['location_key']}",
                   "location_key": b["location_key"]} for b in basins]  # fmt: skip
        check(api.post(f"/datasets/{name}_series/data", json=series))
        check(api.post(f"/datasets/{name}/data", json=values(basins, prefix, role == "simulated"),
                       params={"unit": "m3/s"}))  # fmt: skip
        print(f"✓ {name}: {len(basins) * DAYS} values")

    build = check(api.put(f"/datasets/{LAYER}/tiles")).json()
    while build["status"] in ("queued", "running"):
        time.sleep(2)
        build = check(api.get(f"/datasets/{LAYER}/tiles")).json()
    if build["status"] != "succeeded":
        sys.exit(f"✗ tiles {build['status']}: {build.get('error')}")
    print(f"✓ tiles: {build['features']} features, {build['bytes'] / 1e3:.0f} kB")

    spec = {
        "version": 1, "name": SLUG,
        "inputs": {"primary": {"dataset": OBS}, "secondary": [{"dataset": SIM}]},
        "pair": {"on_attribute": "location_key"},
        "aggregate": [{"group_by": ["primary_series_key", "secondary_dataset"],
                       "metrics": ["count", "kling_gupta_efficiency", "relative_bias"]}],
    }  # fmt: skip
    check(api.put(f"/evaluations/{SLUG}", json=spec))
    run = check(api.post(f"/evaluations/{SLUG}/runs", json={"full": True})).json()
    while run["status"] in ("queued", "running"):
        time.sleep(3)
        run = check(api.get(f"/runs/{run['id']}")).json()
    if run["status"] != "succeeded":
        sys.exit(f"✗ run {run['status']}: {run.get('error')}")
    print(f"✓ evaluation {SLUG}: run {run['id']}")

    check(api.put(f"/dashboards/{SLUG}", json={
        "title": "Basin skill",
        "panels": [{"id": "map", "type": "map", "title": "KGE by basin",
                    "source": {"evaluation": SLUG}, "color": "kling_gupta_efficiency",
                    "layout": {"x": 0, "y": 0, "w": 12, "h": 9}}],
    }))  # fmt: skip
    print(f"✓ dashboard: https://{HOST}/projects/{project}/dashboards/{SLUG}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "user")
