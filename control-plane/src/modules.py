"""The control plane's modules (ADR-0028): the platform, always on, and the modules
that add to it. Registering one adds its job and run kinds; the app also serves its
routes."""

from src import registry
from src.jobs import DRAIN
from src.registry import JobKind, Module
from src.routes import (
    datasets,
    domains,
    job_grants,
    me,
    projects,
    runs,
    tiles,
    tokens,
)

PLATFORM = Module(
    "platform",
    routers=(
        projects.router,
        datasets.router,
        tiles.router,
        domains.router,
        job_grants.router,
        runs.router,
        tokens.router,
        me.router,
    ),
    job_kinds=(
        tiles.JOB_KIND,
        JobKind(DRAIN, entry="src.jobs.drain:drain", builds_tiles=True),
    ),
)

# Each module's definition, imported only when it's registered.
MODULES = {
    "evaluation": "src.routes.evaluations:MODULE",
    "gridded": "src.routes.gridded_runs:MODULE",
    "uploads": "src.routes.uploads:MODULE",
}


def register(names: tuple[str, ...] = ()) -> list[Module]:
    """Register the platform and these modules (none named: every module); return
    them, the platform first."""
    unknown = set(names) - set(MODULES)
    if unknown:
        raise ValueError(
            f"Unknown modules {sorted(unknown)} (CONTROL_PLANE_MODULES); "
            f"known: {', '.join(MODULES)}"
        )
    modules = [PLATFORM, *(registry.load(MODULES[name]) for name in names or MODULES)]
    for module in modules:
        registry.register(module)
    return modules
