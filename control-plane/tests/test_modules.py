"""The module switch (ADR-0028): a deployment serves the platform and the modules
``CONTROL_PLANE_MODULES`` names. Each case builds the app in its own process, since
the app registers its modules once, on import."""

import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

APP = """
import json
from src import registry
from src.main import app
doc = app.openapi()
print(json.dumps({
    "modules": sorted(registry.MODULES),
    "job_kinds": sorted(registry.JOB_KINDS),
    "run_kinds": sorted(registry.RUN_KINDS),
    "paths": {p: sorted(ops) for p, ops in doc["paths"].items()},
    "schemas": sorted(doc["components"]["schemas"]),
}))
"""


def _app(modules: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "CONTROL_PLANE_MODULES": modules}
    return subprocess.run(
        [sys.executable, "-c", APP],
        cwd=Path(__file__).parents[1],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _served(modules: str) -> dict:
    done = _app(modules)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


def test_every_module_by_default():
    app = _served("")
    assert app["modules"] == ["evaluation", "gridded", "platform", "uploads"]
    assert app["job_kinds"] == [
        "drain",
        "evaluation",
        "mean_areal",
        "tiles",
        "upload",
        "weights",
    ]
    assert "post" in app["paths"]["/v1/projects/{name}/runs"]


def test_only_the_named_modules_are_served():
    app = _served("gridded")
    assert app["modules"] == ["gridded", "platform"]
    assert app["job_kinds"] == ["drain", "mean_areal", "tiles", "weights"]
    assert app["run_kinds"] == ["mean_areal", "weights"]
    paths = app["paths"]
    assert not [p for p in paths if "/evaluations" in p or "/dashboards" in p]
    assert not [p for p in paths if "/uploads" in p]
    assert "/v1/projects/{name}/runs/plan" not in paths
    # The platform's: runs of the kinds served, and datasets and their tiles.
    assert paths["/v1/projects/{name}/runs"] == ["get", "post"]
    assert "/v1/projects/{name}/datasets/{dataset}/tiles" in paths
    assert paths["/v1/projects/{name}/repos"] == ["get", "post"]
    assert "SpecJson" not in app["schemas"]


def test_without_a_kind_that_starts_at_post_runs_there_is_none():
    app = _served("evaluation,uploads")
    assert app["run_kinds"] == ["evaluation"]
    assert app["paths"]["/v1/projects/{name}/runs"] == ["get"]
    assert "/v1/projects/{name}/evaluations" in app["paths"]
    assert not [p for p in app["paths"] if "/repos" in p]


def test_an_unknown_module_stops_the_app():
    done = _app("gridded,nope")
    assert done.returncode != 0
    assert "Unknown modules ['nope']" in done.stderr


def test_every_file_is_in_the_platform_or_one_module():
    """So the import contracts (pyproject.toml) cover new files too."""
    root = Path(__file__).parents[1]
    contracts = tomllib.loads((root / "pyproject.toml").read_text())["tool"][
        "importlinter"
    ]["contracts"]
    groups = [set(c["source_modules"]) for c in contracts]
    files = {
        ".".join(p.relative_to(root).with_suffix("").parts)
        for p in (root / "src").rglob("*.py")
    }
    # The composition root, the one schema, and packages (their modules are listed).
    left_out = {"src.main", "src.models", "src.jobs.__init__", "src.routes.__init__"}
    for name in sorted(files - left_out):
        assert sum(name in g for g in groups) == 1, name


def test_a_run_kind_needs_a_job_kind_of_its_name():
    from src import registry
    from src.registry import JobKind, Module, RunKind

    module = Module(
        "mismatched",
        job_kinds=(JobKind("mismatched_job", entry="x:y"),),
        run_kinds=(RunKind("mismatched_run"),),
    )
    with pytest.raises(ValueError, match="no job kind of its name"):
        registry.register(module)
    assert "mismatched" not in registry.MODULES
    assert "mismatched_job" not in registry.JOB_KINDS
