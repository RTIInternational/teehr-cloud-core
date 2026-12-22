"""What modules add to the control plane (ADR-0028): their routes, job kinds and run
kinds. The platform reads them here and never names a module; ``src.modules`` says
which modules a deployment registers.

A job kind says how the job grant keeps its record current (:class:`JobRecord`), the
datasets its job may write, whether it fans out, its image and environment, and its
pod's entry, as ``module:function`` (imported in the pod only when it runs, so the
control plane's image never loads another image's code). A run kind is a kind of
``runs`` row: how a run shows, and, if it starts at ``POST /runs``, its body and how
it starts. Its runs' jobs are of the job kind of the same name, from the same module.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter

if TYPE_CHECKING:
    from pydantic import BaseModel
    from sqlalchemy.orm import Session

    from src.config import Settings
    from src.models import Job, Run
    from src.staging import Staging


@dataclass(frozen=True)
class GrantContext:
    """What the job grant's hooks may use."""

    session: Session
    settings: Settings
    staging: Staging | None = None
    tiles: Staging | None = None


@dataclass(frozen=True)
class Outcome:
    """How a job finished, as its pod reported."""

    ok: bool
    result: dict | None
    problems: list[str] | None
    error: str | None


class JobRecord:
    """The row a kind's job was started for (an upload, a run, a tiles build), kept
    current by the job grant. Every hook is optional."""

    def find(self, session: Session, job: Job) -> Any:
        return None

    def task(self, ctx: GrantContext, job: Job, row: Any) -> dict:
        """What the pod's task adds, besides the job, its kind and project."""
        return {}

    def started(self, row: Any, now: datetime) -> None:
        pass

    def progress(self, row: Any, rows_done: int) -> None:
        pass

    def finished(self, ctx: GrantContext, job: Job, row: Any, outcome: Outcome) -> None:
        pass

    def writes(self, session: Session, job: Job, row: Any) -> set[str]:
        """The datasets the job may report writes to (ADR-0016)."""
        return set()


@dataclass(frozen=True)
class JobKind:
    name: str
    #: ``module:function`` a job's pod calls with (client, task): its result.
    entry: str
    record: JobRecord = field(default_factory=JobRecord)
    #: ``module:function`` a fanned-out job's other pods call with (client, task).
    worker: str | None = None
    #: Its pods work a shard queue (ADR-0017).
    sharded: bool = False
    #: It may build a layer's tiles itself (``/v1/job-grants/tiles``).
    builds_tiles: bool = False
    #: Its image (default: the control plane's) and the environment it adds.
    image: Callable[[Settings], str | None] | None = None
    env: Callable[[Settings], list[dict]] | None = None


@dataclass(frozen=True)
class RunKind:
    name: str
    #: A run's fields beyond the shared ones (``RunOut``), e.g. its task as shown.
    shown: Callable[[Run], dict] = lambda run: {}
    #: ``GET /runs`` lists it when no ``kind`` is asked for.
    listed_by_default: bool = False
    #: Its ``POST /runs`` body (with a ``kind`` field) and how it starts; none if it
    #: starts elsewhere.
    body: type[BaseModel] | None = None
    start: Callable[..., Run] | None = None


@dataclass(frozen=True)
class Module:
    name: str
    routers: tuple[APIRouter, ...] = ()
    job_kinds: tuple[JobKind, ...] = ()
    run_kinds: tuple[RunKind, ...] = ()


JOB_KINDS: dict[str, JobKind] = {}
RUN_KINDS: dict[str, RunKind] = {}
MODULES: dict[str, Module] = {}


def register(module: Module) -> None:
    """Add a module's kinds (once; registering it again changes nothing)."""
    if module.name in MODULES:
        return
    for kind in module.job_kinds:
        if kind.name in JOB_KINDS:
            raise ValueError(f"job kind {kind.name} is registered twice")
    jobs = {k.name for k in module.job_kinds}
    for kind in module.run_kinds:
        if kind.name in RUN_KINDS:
            raise ValueError(f"run kind {kind.name} is registered twice")
        if kind.name not in jobs:  # a run's job kind is its run kind
            raise ValueError(f"run kind {kind.name} has no job kind of its name")
    MODULES[module.name] = module
    JOB_KINDS.update((k.name, k) for k in module.job_kinds)
    RUN_KINDS.update((k.name, k) for k in module.run_kinds)


def job_kind(name: str) -> JobKind | None:
    return JOB_KINDS.get(name)


def load(path: str) -> Callable:
    """The function a ``module:function`` path names, imported now."""
    module, _, name = path.partition(":")
    return getattr(importlib.import_module(module), name)
