"""Control-plane tables (all in the ``control_plane`` schema)."""

import uuid
from datetime import UTC, datetime
from enum import StrEnum

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Double,
    Enum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.orm import Mapped, foreign, mapped_column, relationship

from src.db import SCHEMA, Base


class ProjectKind(StrEnum):
    SYSTEM = "system"  # public, platform (ADR-0001); provisioned at bootstrap
    TENANT = "tenant"  # created through the API; members only


class ProjectStatus(StrEnum):
    PENDING = "pending"  # recorded, namespace/storage not provisioned yet
    READY = "ready"
    FAILED = "failed"


class Role(StrEnum):
    READ = "read"
    WRITE = "write"
    ADMIN = "admin"

    @property
    def rank(self) -> int:
        return {Role.READ: 1, Role.WRITE: 2, Role.ADMIN: 3}[self]


def _enum(enum_cls: type[StrEnum]) -> Enum:
    # VARCHAR + CHECK rather than a native Postgres enum: portable to SQLite and
    # easy to extend in a migration.
    return Enum(
        enum_cls,
        native_enum=False,
        length=16,
        values_callable=lambda e: [m.value for m in e],
        validate_strings=True,
    )


def _fk(table: str) -> ForeignKey:
    return ForeignKey(f"{SCHEMA}.{table}.id", ondelete="CASCADE")


class User(Base):
    """Who a Keycloak subject is, to show people by name: learned from their tokens as
    they use the API (and, for earlier users, from memberships and personal tokens).
    The tables keep subjects (``created_by`` and the like); this only names them."""

    __tablename__ = "users"

    subject: Mapped[str] = mapped_column(String(255), primary_key=True)
    username: Mapped[str | None] = mapped_column(String(255))
    email: Mapped[str | None] = mapped_column(String(255))
    # What they've chosen in the web app's settings (src/routes/me.py Preferences);
    # null until they save any.
    preferences: Mapped[dict | None] = mapped_column(JSON)
    seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )


def display_name(user: User | None, subject: str | None) -> str | None:
    """A person's name to show: their username, else email, else the subject."""
    if user is not None and (user.username or user.email):
        return user.username or user.email
    return subject


class Project(Base):
    __tablename__ = "projects"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(60), unique=True)
    display_name: Mapped[str | None] = mapped_column(String(200))
    description: Mapped[str | None] = mapped_column(Text)
    kind: Mapped[ProjectKind] = mapped_column(
        _enum(ProjectKind), default=ProjectKind.TENANT
    )
    status: Mapped[ProjectStatus] = mapped_column(
        _enum(ProjectStatus), default=ProjectStatus.PENDING
    )
    # Why provisioning last failed (None when pending or ready).
    status_detail: Mapped[str | None] = mapped_column(Text)
    # The project's storage prefix (its namespace location), once provisioned.
    storage_location: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    members: Mapped[list["Membership"]] = relationship(
        back_populates="project", cascade="all, delete-orphan", passive_deletes=True
    )


class Membership(Base):
    __tablename__ = "memberships"

    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"), primary_key=True)
    # Keycloak `sub` of the member.
    subject: Mapped[str] = mapped_column(String(255), primary_key=True)
    username: Mapped[str | None] = mapped_column(String(255))
    role: Mapped[Role] = mapped_column(_enum(Role))
    added_by: Mapped[str] = mapped_column(String(255))
    added_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    project: Mapped[Project] = relationship(back_populates="members")


class Dataset(Base):
    """A project's registered dataset: one Iceberg table in the project namespace,
    with its declared columns (the schema writes are checked against)."""

    __tablename__ = "datasets"
    __table_args__ = (UniqueConstraint("project_id", "name"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    name: Mapped[str] = mapped_column(String(60))
    kind: Mapped[str] = mapped_column(String(32))
    description: Mapped[str | None] = mapped_column(Text)
    # [{"name", "type", "required", "doc"}], as declared at registration.
    columns: Mapped[list[dict] | None] = mapped_column(JSON)
    # Columns that identify a row (Iceberg identifier fields); used by upserts.
    key_columns: Mapped[list[str] | None] = mapped_column(JSON)
    # Typed datasets: their dataset-level metadata (role, variable, unit, ...),
    # also mirrored into the Iceberg table properties.
    properties: Mapped[dict | None] = mapped_column(JSON)
    table_identifier: Mapped[str | None] = mapped_column(String(200))
    created_by: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # The latest write whose follow-up work (a timeseries' inventory, a layer's
    # tiles) hasn't been done; null when there's none (src/drain.py).
    pending_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DatasetWrite(Base):
    """Lineage for one write through the API."""

    __tablename__ = "dataset_writes"
    __table_args__ = (
        Index("ix_dataset_writes_dataset_written_at", "dataset_id", "written_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    dataset_id: Mapped[uuid.UUID] = mapped_column(_fk("datasets"))
    mode: Mapped[str] = mapped_column(String(16))
    filter: Mapped[str | None] = mapped_column(Text)
    rows: Mapped[int] = mapped_column(BigInteger)
    # Timeseries: the unit the values arrived in (stored converted to the
    # canonical unit), and how many new series keys the write added.
    unit: Mapped[str | None] = mapped_column(String(64))
    series_added: Mapped[int | None] = mapped_column(BigInteger)
    # What was written but may be wrong (e.g. crosswalk keys not found).
    notes: Mapped[list[str] | None] = mapped_column(JSON)
    # Timeseries: the months (YYYY-MM, UTC) of value_time the rows touched, so an
    # incremental run knows what changed; null when unknown (an overwrite).
    months: Mapped[list[str] | None] = mapped_column(JSON)
    snapshot_id: Mapped[int | None] = mapped_column(BigInteger)
    written_by: Mapped[str] = mapped_column(String(255))
    # Set here (microseconds) so quick successive writes keep their order.
    written_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )


class JobStatus(StrEnum):
    QUEUED = "queued"  # created; its pod hasn't reported in
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class DelegatedSession(Base):
    """A user's stored login, which the control plane acts as them with (ADR-0018):
    their refresh token (sealed) and the access token last minted from it (sealed,
    cached until near its expiry). ``kind``: ``job`` (from token exchange, bound
    to the login session the job was started in) or ``personal`` (an offline
    session behind a personal token)."""

    __tablename__ = "delegated_sessions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    subject: Mapped[str] = mapped_column(String(255))
    kind: Mapped[str] = mapped_column(String(16))
    refresh_token: Mapped[str | None] = mapped_column(Text)
    access_token: Mapped[str | None] = mapped_column(Text)
    access_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class PersonalToken(Base):
    """A user's token for scripts, CI and the CLI (ADR-0018): a bearer secret
    (stored hashed) that acts as them through an offline delegated session, within
    its scopes (``read``, ``write``) and, if set, its projects."""

    __tablename__ = "personal_tokens"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(100))
    subject: Mapped[str] = mapped_column(String(255))
    username: Mapped[str | None] = mapped_column(String(255))
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    # The start of the secret, to tell tokens apart in a list.
    hint: Mapped[str] = mapped_column(String(16))
    scopes: Mapped[list[str]] = mapped_column(JSON)
    projects: Mapped[list[str] | None] = mapped_column(JSON)
    session_id: Mapped[uuid.UUID] = mapped_column(_fk("delegated_sessions"))
    session: Mapped[DelegatedSession] = relationship()
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Job(Base):
    """Work a user started through the API, run as a Kubernetes Job (ADR-0014).

    The pod acts as the caller with a job grant: an opaque token (stored hashed)
    it exchanges here for access tokens from the caller's delegated session
    (ADR-0018).
    """

    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    kind: Mapped[str] = mapped_column(String(32))
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    created_by: Mapped[str] = mapped_column(String(255))
    status: Mapped[JobStatus] = mapped_column(
        _enum(JobStatus), default=JobStatus.QUEUED
    )
    # The Kubernetes Job running it.
    k8s_name: Mapped[str | None] = mapped_column(String(128))
    grant_hash: Mapped[str] = mapped_column(String(64), unique=True)
    grant_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    session_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.delegated_sessions.id", ondelete="SET NULL")
    )
    session: Mapped[DelegatedSession | None] = relationship()
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # What every pod working the job's shards needs beyond the task (ADR-0017), e.g.
    # a run's mode and months, the pinned snapshots, settings found in planning.
    shard_plan: Mapped[dict | None] = mapped_column(JSON)


class JobLog(Base):
    """A line a job logged (a run's plan, shards and writes; a load's steps), sent
    through its grant so it outlives the job's pods. ``id`` orders a job's lines
    across its pods; readers page with it."""

    __tablename__ = "job_logs"

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    job_id: Mapped[uuid.UUID] = mapped_column(_fk("jobs"), index=True)
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    level: Mapped[str] = mapped_column(String(16))
    pod: Mapped[str | None] = mapped_column(String(255))
    message: Mapped[str] = mapped_column(Text)


class UploadStatus(StrEnum):
    AWAITING_FILE = "awaiting_file"  # created; the file may or may not be there yet
    INSPECTED = "inspected"  # read, mapping proposed
    QUEUED = "queued"  # load job accepted
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Upload(Base):
    """A file uploaded to staging to be loaded into a dataset (Phase 3)."""

    __tablename__ = "uploads"
    __table_args__ = (Index("ix_uploads_project_created", "project_id", "created_at"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    filename: Mapped[str] = mapped_column(String(255))
    format: Mapped[str] = mapped_column(String(16))
    kind: Mapped[str] = mapped_column(String(32))
    # Where the file is staged: a key in the staging bucket.
    object_key: Mapped[str] = mapped_column(String(512))
    status: Mapped[UploadStatus] = mapped_column(
        _enum(UploadStatus), default=UploadStatus.AWAITING_FILE
    )
    # The load job (the latest, if retried).
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.jobs.id", ondelete="SET NULL")
    )
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)
    preview: Mapped[dict | None] = mapped_column(JSON)
    mapping: Mapped[dict | None] = mapped_column(JSON)
    dataset: Mapped[dict | None] = mapped_column(JSON)
    rows_done: Mapped[int] = mapped_column(BigInteger, default=0)
    result: Mapped[dict | None] = mapped_column(JSON)
    problems: Mapped[list[str] | None] = mapped_column(JSON)
    error: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


# --- domains ----------------------------------------------------------------
#
# Units, periods and variables a dataset's metadata must name. A row with no
# project is public (managed by platform admins); a project's own rows are added
# by its writers. A name is defined once across public and a project's rows, so
# it means the same thing everywhere it's visible.


def _public_unique(table: str, column: str) -> Index:
    """Public names are unique (a plain unique constraint lets NULL projects
    repeat)."""
    return Index(
        f"uq_{table}_public_{column}",
        column,
        unique=True,
        postgresql_where=text("project_id IS NULL"),
        sqlite_where=text("project_id IS NULL"),
    )


class Unit(Base):
    """A UCUM unit and its affine conversion to SI: ``si = value * to_si + offset``
    (ADR-0005), with the other spellings it's known by."""

    __tablename__ = "units"
    __table_args__ = (
        UniqueConstraint("project_id", "symbol"),
        _public_unique("units", "symbol"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID | None] = mapped_column(_fk("projects"))
    symbol: Mapped[str] = mapped_column(String(64))
    dimension: Mapped[str] = mapped_column(String(64))
    to_si: Mapped[float] = mapped_column(Double)
    offset: Mapped[float] = mapped_column(Double, default=0.0)
    description: Mapped[str | None] = mapped_column(Text)
    # Other spellings accepted wherever a unit is given (CF/UDUNITS, e.g. "ft3 s-1",
    # and common ones, "cfs"); stored and returned as the symbol.
    aliases: Mapped[list[str] | None] = mapped_column(JSON)
    # How to show it to people (ft³/s, °C); null: the symbol.
    label: Mapped[str | None] = mapped_column(String(32))


class Period(Base):
    """The span of time a value covers (ADR-0012); a row fills only the columns
    its form uses."""

    __tablename__ = "periods"
    __table_args__ = (
        UniqueConstraint("project_id", "name"),
        _public_unique("periods", "name"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID | None] = mapped_column(_fk("projects"))
    name: Mapped[str] = mapped_column(String(60))
    form: Mapped[str] = mapped_column(String(16))
    length: Mapped[str | None] = mapped_column(String(32))  # ISO 8601 duration
    value_time_at: Mapped[str | None] = mapped_column(String(8))  # start | end
    # --MM-DD, inclusive ("start"/"end" are SQL keywords, hence the names).
    start: Mapped[str | None] = mapped_column("span_start", String(8))
    end: Mapped[str | None] = mapped_column("span_end", String(8))
    description: Mapped[str | None] = mapped_column(Text)


class Variable(Base):
    """What is measured; values of it are stored in its canonical unit."""

    __tablename__ = "variables"
    __table_args__ = (
        UniqueConstraint("project_id", "name"),
        _public_unique("variables", "name"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID | None] = mapped_column(_fk("projects"))
    name: Mapped[str] = mapped_column(String(60))
    canonical_unit: Mapped[str] = mapped_column(String(64))
    description: Mapped[str | None] = mapped_column(Text)


class Evaluation(Base):
    """A saved evaluation: a spec under a name, versioned (warehouse data model,
    "Evaluation outputs"). Each version's runs write ``results_<slug>_v<version>``."""

    __tablename__ = "evaluations"
    __table_args__ = (UniqueConstraint("project_id", "slug"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    slug: Mapped[str] = mapped_column(String(45))
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class EvaluationVersion(Base):
    """One version of an evaluation's spec; never changed once saved."""

    __tablename__ = "evaluation_versions"
    __table_args__ = (UniqueConstraint("evaluation_id", "version"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    evaluation_id: Mapped[uuid.UUID] = mapped_column(_fk("evaluations"))
    version: Mapped[int] = mapped_column(Integer)
    # As given; spec_hash is of the parsed spec, so aliases and key order don't
    # make a new version.
    spec: Mapped[dict] = mapped_column(JSON)
    spec_hash: Mapped[str] = mapped_column(String(64))
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )


class Run(Base):
    """A run, done by a job as its caller: of an evaluation version (Phase 5), or over
    gridded data (ADR-0021: a layer's weights on a repo's grid, or its mean areal
    values from a repo).

    ``task`` is what the job works from, fixed when the run starts: for an evaluation,
    the spec, the datasets it resolved to and the registries (``evaluations.manifest``)
    and the results table; for a gridded run, e.g. the repo, the layer and the method
    or variable. ``result``: what it wrote (rows, input snapshots, engine version)."""

    __tablename__ = "runs"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"), index=True)
    # What it runs: evaluation, weights or mean_areal; each owner names its kinds.
    kind: Mapped[str] = mapped_column(String(32))
    # An evaluation run's version.
    evaluation_version_id: Mapped[uuid.UUID | None] = mapped_column(
        _fk("evaluation_versions")
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.jobs.id", ondelete="SET NULL")
    )
    # A JobStatus value.
    status: Mapped[str] = mapped_column(String(16))
    task: Mapped[dict | None] = mapped_column(JSON)
    result: Mapped[dict | None] = mapped_column(JSON)
    error: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Dashboard(Base):
    """A saved dashboard: a spec (``dashboard_spec``) under a name in a project. Its
    ``version`` goes up only when the spec changes (``spec_hash``); earlier specs
    aren't kept."""

    __tablename__ = "dashboards"
    __table_args__ = (UniqueConstraint("project_id", "name"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    name: Mapped[str] = mapped_column(String(64))
    spec: Mapped[dict] = mapped_column(JSON)
    spec_hash: Mapped[str] = mapped_column(String(64))
    version: Mapped[int] = mapped_column(Integer)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    updated_by: Mapped[str] = mapped_column(String(255))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )


class LayerTiles(Base):
    """A build of a layer's vector tiles (ADR-0026): a job that writes one PMTiles
    archive of the layer at one snapshot. The layer's tiles are its latest succeeded
    build's; a new one's archive replaces the old (which is deleted)."""

    __tablename__ = "layer_tiles"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    dataset_id: Mapped[uuid.UUID] = mapped_column(_fk("datasets"), index=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.jobs.id", ondelete="SET NULL")
    )
    status: Mapped[str] = mapped_column(String(16))
    # Where the archive is in the tiles bucket: <project id>/<dataset id>/<build id>.pmtiles
    object_key: Mapped[str] = mapped_column(String(512))
    # The layer table's snapshot the archive was built from, its features and size.
    snapshot_id: Mapped[int | None] = mapped_column(BigInteger)
    features: Mapped[int | None] = mapped_column(Integer)
    bytes: Mapped[int | None] = mapped_column(BigInteger)
    error: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Repo(Base):
    """An Icechunk repo registered in a project (ADR-0021): where it is and what it
    holds, kept current by its ingest's write reports. A pointer: registering doesn't
    create the repo, which its ingest builds in object storage."""

    __tablename__ = "repos"
    __table_args__ = (UniqueConstraint("project_id", "name"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(_fk("projects"))
    name: Mapped[str] = mapped_column(String(60))
    location: Mapped[str] = mapped_column(String(1024))
    description: Mapped[str | None] = mapped_column(Text)
    grid_name: Mapped[str | None] = mapped_column(String(60))
    append_dim: Mapped[str] = mapped_column(String(64))
    time_step: Mapped[str | None] = mapped_column(String(32))
    # [{"name", "dims", "units", "long_name"}]: the variables along the append axis.
    variables: Mapped[list[dict]] = mapped_column(JSON)
    # The first and last written steps on the append axis; null when none are.
    first_step: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_step: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_by: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RepoWrite(Base):
    """One commit an ingest made to a repo, as it reported it."""

    __tablename__ = "repo_writes"
    __table_args__ = (
        Index("ix_repo_writes_repo_written_at", "repo_id", "written_at"),
        UniqueConstraint("repo_id", "snapshot_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    repo_id: Mapped[uuid.UUID] = mapped_column(_fk("repos"))
    mode: Mapped[str] = mapped_column(String(16))
    snapshot_id: Mapped[str] = mapped_column(String(64))
    # The window of append-axis steps the commit wrote.
    first_step: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_step: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    notes: Mapped[list[str] | None] = mapped_column(JSON)
    written_by: Mapped[str] = mapped_column(String(255))
    written_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        server_default=func.now(),
    )


class JobShard(Base):
    """One shard of a job's work, in the queue its pods work (ADR-0017): an
    evaluation run's observed keys, or a gridded run's segment.

    A pod claims a shard by raising ``attempt``; every later call names it, so a pod
    that lost its shard (its heartbeat lapsed and another pod took it) can't record
    it. ``outputs``: what the shard wrote (its state part, its pairs file, ...)."""

    __tablename__ = "job_shards"
    __table_args__ = (UniqueConstraint("job_id", "index"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    job_id: Mapped[uuid.UUID] = mapped_column(_fk("jobs"))
    index: Mapped[int] = mapped_column(Integer)
    keys: Mapped[list | None] = mapped_column(JSON)
    # queued | running | done | failed
    status: Mapped[str] = mapped_column(String(16), default="queued")
    attempt: Mapped[int] = mapped_column(Integer, default=0)
    worker: Mapped[str | None] = mapped_column(String(255))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    outputs: Mapped[dict | None] = mapped_column(JSON)
    error: Mapped[str | None] = mapped_column(Text)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


def _named(cls: type, column: str) -> None:
    """Give ``cls.<column>`` (a subject) ``<column>_name``: the person's name to show,
    from :class:`User` (loaded with the rows, one query per load)."""
    user = f"{column}_user"
    setattr(
        cls,
        user,
        relationship(
            User,
            primaryjoin=lambda: foreign(getattr(cls, column)) == User.subject,
            viewonly=True,
            lazy="selectin",
        ),
    )
    setattr(
        cls,
        f"{column}_name",
        property(lambda self: display_name(getattr(self, user), getattr(self, column))),
    )


for _cls, _column in [
    (Project, "created_by"),
    (Membership, "added_by"),
    (Dataset, "created_by"),
    (DatasetWrite, "written_by"),
    (Upload, "created_by"),
    (Evaluation, "created_by"),
    (EvaluationVersion, "created_by"),
    (Run, "created_by"),
    (Dashboard, "created_by"),
    (Dashboard, "updated_by"),
]:
    _named(_cls, _column)
