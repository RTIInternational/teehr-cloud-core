"""Seed a local (KinD) control plane from a seed bundle. Local only.

Through the API, as the local ``admin`` user (password = username, as every local
user), so seeding exercises the same paths a client uses.

A bundle is a directory with a ``bundle.json``: its projects, each with datasets to
register (``create``: the body ``POST /datasets`` takes) and fill (``data``: a
``.parquet`` file sent as Arrow, or a ``.json`` file of rows; ``unit``: the data's
unit; ``mode``: the write's, e.g. ``overwrite`` for percentiles, which have no
key; ``series``: rows for the dataset's series table), members, and evaluation
specs (``.json`` or ``.yaml``) to save and run. ``SEED_BUNDLE`` names it; the
default is this directory's ``bundle``, teehr-core's hydro test fixture (three
gages, a few days of NWM 3.1, a demo project). A deployment can give its own (the
Garden variable ``localSeed``).

Safe to run again: projects and datasets are created when missing and written only
while empty (so a redeploy doesn't touch them, and runs after it stay incremental);
saving an unchanged evaluation saves nothing; runs only start for evaluations
without results.
"""

import base64
import json
import os
import sys
import time
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

HERE = Path(__file__).parent
BUNDLE = Path(os.environ.get("SEED_BUNDLE") or HERE / "bundle")
API = os.environ.get("API_URL", "http://teehr-control-plane:8000") + "/v1"
TOKEN_URL = os.environ.get(
    "TOKEN_URL",
    "http://keycloak-service:8080/realms/teehr/protocol/openid-connect/token",
)
CLIENT_ID = os.environ.get("CLIENT_ID", "jupyterhub")
CLIENT_SECRET = os.environ.get("CLIENT_SECRET", "local-jupyterhub-client-secret")
ARROW = "application/vnd.apache.arrow.stream"
#: How often and how long (seconds) to try starting a run while the project is at
#: its limit of running jobs.
RUN_SLOT_POLL = 10
RUN_SLOT_WAIT = 1200


def log(msg: str) -> None:
    print(msg, flush=True)


def sign_in(user: str) -> str:
    resp = httpx.post(
        TOKEN_URL,
        data={"grant_type": "password", "client_id": CLIENT_ID,
              "client_secret": CLIENT_SECRET, "username": user, "password": user},
        timeout=30,
    )  # fmt: skip
    resp.raise_for_status()
    return resp.json()["access_token"]


def subject(token: str) -> str:
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))[
        "sub"
    ]


class Api:
    def __init__(self, user: str):
        self.user = user
        self.http = httpx.Client(base_url=API, timeout=300)
        self.sign_in()

    def sign_in(self) -> None:
        """A new token (e.g. to carry a project role just granted)."""
        self.http.headers["Authorization"] = f"Bearer {sign_in(self.user)}"

    def call(self, method: str, path: str, ok=(200, 201, 202, 204), **kwargs):
        resp = self.http.request(method, path, **kwargs)
        if resp.status_code not in ok:
            sys.exit(f"{method} {path}: HTTP {resp.status_code}: {resp.text[:2000]}")
        return resp

    def exists(self, path: str) -> bool:
        return self.call("GET", path, ok=(200, 404)).status_code == 200

    def empty(self, project: str, dataset: str) -> bool:
        resp = self.call("GET", f"/projects/{project}/datasets/{dataset}/data",
                         params={"limit": 1})  # fmt: skip
        return not resp.json()["rows"]

    def write_arrow(self, project: str, dataset: str, table: pa.Table, **params):
        """Write ``table`` (upserted)."""
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        self.call(
            "POST", f"/projects/{project}/datasets/{dataset}/data",
            params=params, content=sink.getvalue().to_pybytes(),
            headers={"Content-Type": ARROW},
        )  # fmt: skip
        log(f"  wrote {table.num_rows} rows to {project}.{dataset}")

    def write_json(self, project: str, dataset: str, rows: list[dict], **params):
        """Write ``rows`` as they are."""
        self.call("POST", f"/projects/{project}/datasets/{dataset}/data",
                  params=params, json=rows)  # fmt: skip
        log(f"  wrote {len(rows)} rows to {project}.{dataset}")


def rows(path: Path) -> pa.Table | list[dict]:
    """A data file's rows: Arrow from Parquet, a list from JSON."""
    if path.suffix == ".parquet":
        return pq.read_table(path)
    return json.loads(path.read_text())


def write(api: Api, project: str, dataset: str, path: Path, **params) -> bool:
    """Write ``path``'s rows to ``dataset`` if it's empty; whether it did."""
    if not api.empty(project, dataset):
        return False
    data = rows(path)
    if isinstance(data, list):
        api.write_json(project, dataset, data, **params)
    else:
        api.write_arrow(project, dataset, data, **params)
    return True


def ensure_dataset(api: Api, project: str, body: dict) -> None:
    if api.exists(f"/projects/{project}/datasets/{body['name']}"):
        return
    api.call("POST", f"/projects/{project}/datasets", json=body)
    log(f"  registered {project}.{body['name']}")


def ready(api: Api, project: str) -> None:
    """Provision ``project`` until it's ready."""
    for _ in range(10):
        status = api.call("GET", f"/projects/{project}").json()["status"]
        if status == "ready":
            return
        api.call("POST", f"/projects/{project}/provision", ok=(200, 202, 409))
        time.sleep(3)
    sys.exit(f"project {project} isn't ready")


def seed_datasets(api: Api, project: str, datasets: list[dict]) -> None:
    for entry in datasets:
        body = entry["create"]
        name = body["name"]
        ensure_dataset(api, project, body)
        if "data" not in entry:
            continue
        params = {k: entry[k] for k in ("unit", "mode") if k in entry}
        written = write(api, project, name, BUNDLE / entry["data"], **params)
        if written and "series" in entry:
            # Its series' attributes, once the writes have added the series.
            series = body.get("series_table") or f"{name}_series"
            data = rows(BUNDLE / entry["series"])
            if isinstance(data, list):
                api.write_json(project, series, data)
            else:
                api.write_arrow(project, series, data)


def spec(path: Path) -> dict:
    text = path.read_text()
    return json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)


def seed_evaluations(api: Api, project: str, paths: list[str]) -> None:
    for relative in paths:
        path = BUNDLE / relative
        slug = path.stem
        saved = api.call("PUT", f"/projects/{project}/evaluations/{slug}",
                         json=spec(path)).json()  # fmt: skip
        log(f"  {slug}: version {saved['version']}"
            + (" (saved)" if saved["changed"] else ""))  # fmt: skip
        results = f"/projects/{project}/datasets/results_{slug}_v{saved['version']}"
        runs = api.call("GET", f"/projects/{project}/evaluations/{slug}/runs").json()
        going = [r for r in runs if r["status"] in ("queued", "running")]
        if not api.exists(results) and not going:
            run = start_run(api, project, slug)
            log(f"  {slug}: started run {run['id']}")


def start_run(api: Api, project: str, slug: str) -> dict:
    """Start a run of ``slug``, waiting while the project has as many jobs running
    as it may (HTTP 429)."""
    path = f"/projects/{project}/evaluations/{slug}/runs"
    waited = 0
    while True:
        resp = api.call("POST", path, ok=(200, 201, 202, 429))
        if resp.status_code != 429:
            return resp.json()
        if waited == 0:
            log(f"  {slug}: waiting for a run slot ({resp.json().get('detail', '')})")
        time.sleep(RUN_SLOT_POLL)
        waited += RUN_SLOT_POLL
        api.sign_in()  # the token may expire while waiting
        if waited >= RUN_SLOT_WAIT:
            sys.exit(f"{slug}: no run slot in {project} after {waited}s")


def seed_project(api: Api, entry: dict) -> None:
    project = entry["name"]
    log(f"{project}:")
    if "create" in entry and not api.exists(f"/projects/{project}"):
        api.call("POST", "/projects", json={"name": project, **entry["create"]})
        log(f"  created {project}")
    ready(api, project)
    if entry.get("members"):
        for user, role in entry["members"].items():
            api.call("PUT", f"/projects/{project}/members/{subject(sign_in(user))}",
                     json={"role": role})  # fmt: skip
        api.sign_in()  # carries the project roles now
    seed_datasets(api, project, entry.get("datasets", []))
    seed_evaluations(api, project, entry.get("evaluations", []))


def main() -> None:
    bundle = json.loads((BUNDLE / "bundle.json").read_text())
    log(f"seeding {BUNDLE}: {bundle.get('description', '')}")
    api = Api("admin")
    for entry in bundle["projects"]:
        seed_project(api, entry)
    log("seeded")


if __name__ == "__main__":
    main()
