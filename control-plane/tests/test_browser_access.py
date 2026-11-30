"""CORS for the deployment's pages, and compressed responses."""

import dataclasses

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from src.config import get_settings
from src.main import add_browser_access

ORIGIN = "https://dashboards.example.org"


def app_with(origins: tuple[str, ...]) -> TestClient:
    app = FastAPI()

    @app.get("/rows")
    def rows() -> JSONResponse:
        return JSONResponse(
            {"rows": ["x" * 50] * 100}, headers={"X-Next-Cursor": "c", "X-Unit": "m3/s"}
        )

    settings = dataclasses.replace(get_settings(), cors_origins=origins)
    add_browser_access(app, settings)
    return TestClient(app)


def test_the_deployments_pages_may_call_and_read_the_paging_headers():
    client = app_with((ORIGIN,))
    pre = client.options(
        "/rows",
        headers={"Origin": ORIGIN, "Access-Control-Request-Method": "GET",
                 "Access-Control-Request-Headers": "authorization"},
    )  # fmt: skip
    assert pre.status_code == 200
    assert pre.headers["access-control-allow-origin"] == ORIGIN
    assert pre.headers["access-control-allow-credentials"] == "true"
    got = client.get("/rows", headers={"Origin": ORIGIN})
    exposed = got.headers["access-control-expose-headers"].lower()
    assert "x-next-cursor" in exposed and "x-unit" in exposed
    other = client.get("/rows", headers={"Origin": "https://elsewhere.example"})
    assert "access-control-allow-origin" not in other.headers


def test_no_origins_no_cors_headers():
    got = app_with(()).get("/rows", headers={"Origin": ORIGIN})
    assert "access-control-allow-origin" not in got.headers


def test_any_origin_goes_without_credentials():
    got = app_with(("*",)).get("/rows", headers={"Origin": ORIGIN})
    assert got.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in got.headers


def test_responses_are_compressed():
    got = app_with(()).get("/rows", headers={"Accept-Encoding": "gzip"})
    assert got.headers["content-encoding"] == "gzip"


def test_binary_reads_are_not_compressed():
    got = app_with(()).get(
        "/rows",
        headers={
            "Accept-Encoding": "gzip",
            "Accept": "application/vnd.apache.arrow.stream",
        },
    )
    assert "content-encoding" not in got.headers
