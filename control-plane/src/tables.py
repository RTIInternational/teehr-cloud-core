"""Iceberg table I/O as the caller (Phase 2).

Every call uses the caller's own Keycloak token against Polaris, so Polaris
enforces the caller's project roles and vends storage credentials scoped to the
table. The API never reads or writes project data with its own identity.

PyIceberg does the table work (catalog calls, Parquet I/O, commits); there is no
query engine here. Routes depend on :func:`get_tables`, which tests replace.
"""

import logging
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Literal, Protocol, TypeVar
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow.fs import FileSelector, FileType
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.catalog.rest.auth import AuthManager
from pyiceberg.exceptions import (
    CommitFailedException,
    ForbiddenError,
    NoSuchNamespaceError,
    NoSuchTableError,
    TableAlreadyExistsError,
    UnauthorizedError,
)
from pyiceberg.expressions import AlwaysTrue, BooleanExpression, In
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import Table
from teehr_core import warehouse as wh

# The warehouse rules (layout, conforming rows, writes) are teehr-core's, shared with
# platform producers (ADR-0019); re-exported here for the routes and jobs.
from teehr_core.warehouse import (  # noqa: F401
    COLUMN_TYPES,
    LAYOUT_DEFAULTS,
    DataMismatch,
    Layout,
    conform,
    duplicate_keys,
    iceberg_schema,
    keep_unprovided,
    key_range,
    table_properties,
)

from src.config import Settings, get_settings
from src.duck import COUNT, connection, group_counts, parquet_source, s3_secret

if TYPE_CHECKING:
    from src.expressions import Filter

T = TypeVar("T")


class TableError(Exception):
    """A table operation failed."""


class TableForbidden(TableError):
    """Polaris refused the caller (no role, or a token from before they got one)."""


class NamespaceMissing(TableError):
    """The project's namespace doesn't exist (not provisioned)."""


class TableExists(TableError):
    """A table of that name already exists in the namespace."""


class TableMissing(TableError):
    """The dataset's table isn't in the catalog."""


class WriteConflict(TableError):
    """Another write committed first; retrying is safe."""


# Above this many keys, existing_keys reads the whole column instead.
_IN_FILTER_MAX = 5000

WriteMode = Literal["append", "overwrite", "upsert"]


@dataclass(frozen=True)
class WriteResult:
    snapshot_id: int | None


class SnapshotGone(TableError):
    """A page cursor's snapshot no longer exists (expired); start the read over."""


@dataclass(frozen=True)
class ReadResult:
    """Rows from one snapshot, and which snapshot (None: the table is empty)."""

    rows: pa.Table
    snapshot_id: int | None


@dataclass(frozen=True)
class Coverage:
    """What a table holds, from its metadata alone (no data file is read).

    From the current snapshot's live data files: their rows, count and size; each
    timestamp column's first and last value (the files' bounds); and rows per time
    partition (``2025-03`` by month, ``2025`` by year; none when unpartitioned).
    Rows are the data files' (the warehouse's writers don't make delete files).
    """

    snapshot_id: int | None
    updated_at: datetime | None
    rows: int
    files: int
    bytes: int
    time_ranges: dict[str, tuple[datetime | None, datetime | None]]
    partitions: list[tuple[str, int]]


#: The caller's access token, or a function that gives a current one. A function is asked on
#: every catalog request, so a long write's commit doesn't go out with a token that expired
#: while its files were written (Keycloak's last minutes; #228).
Token = str | Callable[[], str]

#: A further filter on scanned rows: the rows of a batch it keeps.
Keep = Callable[[pa.Table], pa.Table]


class TokenAuth(AuthManager):
    """Catalog auth that asks ``token`` for the bearer token on every request."""

    def __init__(self, token: Callable[[], str]):
        self._token = token

    def auth_header(self) -> str:
        return f"Bearer {self._token()}"


class Tables(Protocol):
    def create_table(
        self,
        token: Token,
        namespace: str,
        name: str,
        columns: list[dict],
        key_columns: list[str] | None = None,
        layout: Layout | None = None,
    ) -> str:
        """Create the table as the caller; returns its storage location."""

    def read(
        self,
        token: Token,
        namespace: str,
        name: str,
        *,
        columns: tuple[str, ...] | None,
        row_filter: BooleanExpression | None,
        snapshot_id: int | None,
        limit: int | None,
        keep: Keep | None = None,
    ) -> ReadResult:
        """Scan as the caller: up to ``limit`` rows, from ``snapshot_id`` (or the
        current snapshot), in the scan's order (fixed for a given snapshot). ``keep``
        filters the scanned rows further (what ``row_filter`` can't say), before
        ``limit``: rows are taken a batch at a time, so a page needn't read the
        table."""

    def count(
        self,
        token: Token,
        namespace: str,
        name: str,
        row_filter: BooleanExpression | None,
        snapshot_id: int | None,
        keep: Keep | None = None,
    ) -> int:
        """Rows matching ``row_filter`` (and ``keep``) in the snapshot, as the
        caller."""

    def current_snapshot(self, token: Token, namespace: str, name: str) -> int | None:
        """The table's current snapshot (None: no data yet), from its metadata, as
        the caller."""

    def coverage(self, token: Token, namespace: str, name: str) -> Coverage:
        """What the table holds, from its metadata, as the caller (:class:`Coverage`)."""

    def distinct(
        self,
        token: Token,
        namespace: str,
        name: str,
        *,
        columns: tuple[str, ...],
        where: str | None,
        compiled: "Filter | None",
        snapshot_id: int | None,
    ) -> ReadResult:
        """The distinct combinations of ``columns`` among the rows ``where`` (the
        shared expression language, ``compiled`` for the table) keeps, each with its
        rows in a ``count_all`` column, as the caller; unordered."""

    def insert_missing(
        self, token: Token, namespace: str, name: str, data: pa.Table
    ) -> int:
        """Insert the rows whose key isn't in the table yet, leaving existing rows
        alone, as the caller. Returns how many were inserted."""

    def merge(
        self,
        token: Token,
        namespace: str,
        name: str,
        data: pa.Table,
        key_columns: list[str],
        provided: list[str],
    ) -> WriteResult:
        """Upsert where only the ``provided`` columns change: a matched row keeps
        its current values in the others, as the caller."""

    def existing_keys(
        self, token: Token, namespace: str, name: str, column: str, values: list[str]
    ) -> set[str]:
        """Which of ``values`` are in the table's ``column``, as the caller."""

    def drop_table(self, token: Token, namespace: str, name: str) -> None:
        """Drop the table and its files, as the caller. A missing table is fine. The
        files may go after this returns (they're no table's then)."""

    def write(
        self,
        token: Token,
        namespace: str,
        name: str,
        data: pa.Table,
        mode: WriteMode,
        overwrite_filter: BooleanExpression | None = None,
        properties: dict[str, str] | None = None,
    ) -> WriteResult:
        """Commit conformed data as the caller (one snapshot). ``properties``: table
        properties the write holds (set in the same commit, before the data is
        written, when the table's differ)."""

    def has_snapshot(
        self, token: Token, namespace: str, name: str, snapshot_id: int
    ) -> bool:
        """Whether ``snapshot_id`` is one of the table's snapshots, as the caller."""

    def write_file(
        self, token: Token, namespace: str, name: str, data: pa.Table, file_name: str
    ) -> str:
        """Write conformed rows as a Parquet file in the table's data location, not
        yet part of the table (ADR-0017: a shard's output); returns its path."""

    def commit_files(
        self,
        token: Token,
        namespace: str,
        name: str,
        paths: list[str],
        overwrite_filter: BooleanExpression | None = None,
    ) -> WriteResult:
        """Replace the rows ``overwrite_filter`` keeps (all, when None) with the
        rows of files :meth:`write_file` wrote, in one commit, as the caller."""

    def delete_files(self, token: Token, namespace: str, name: str, paths: list[str]):
        """Delete files :meth:`write_file` wrote that won't be committed."""


def _partition_label(field: str, value: int | None) -> str | None:
    """A month or year partition's label (Iceberg names those fields ``<column>_month``
    / ``<column>_year``, valued in months or years since 1970); None for others."""
    if value is None:
        return None
    transform = field.rpartition("_")[2]
    if transform == "month":
        year, month = divmod(value, 12)
        return f"{1970 + year}-{month + 1:02d}"
    if transform == "year":
        return str(1970 + value)
    return None


def _utc(t: datetime | None) -> datetime | None:
    """Warehouse times are UTC; a ``timestamp`` column's bounds come without a zone."""
    return t if t is None or t.tzinfo else t.replace(tzinfo=UTC)


def table_coverage(table: Table) -> Coverage:
    """:class:`Coverage` of a loaded table, from its manifests."""
    current = table.current_snapshot()
    timestamps = [
        f.name
        for f in table.schema().fields
        if str(f.field_type).startswith("timestamp")
    ]
    if current is None:
        return Coverage(
            None, None, 0, 0, 0, dict.fromkeys(timestamps, (None, None)), []
        )
    files = table.inspect.files(current.snapshot_id).filter(pc.field("content") == 0)
    counts = files["record_count"].to_pylist()
    bounds: dict[str, tuple[datetime | None, datetime | None]] = {}
    metrics = files["readable_metrics"].combine_chunks() if files.num_rows else None
    for column in timestamps:
        lows: list[datetime] = []
        highs: list[datetime] = []
        if metrics is not None:
            m = metrics.field(column)
            lows = [v for v in m.field("lower_bound").to_pylist() if v is not None]
            highs = [v for v in m.field("upper_bound").to_pylist() if v is not None]
        bounds[column] = (_utc(min(lows, default=None)), _utc(max(highs, default=None)))
    by_partition: dict[str, int] = {}
    for part, rows in zip(files["partition"].to_pylist(), counts, strict=True):
        fields = list((part or {}).items())
        label = _partition_label(*fields[0]) if len(fields) == 1 else None
        if label is not None:
            by_partition[label] = by_partition.get(label, 0) + rows
    return Coverage(
        snapshot_id=current.snapshot_id,
        updated_at=datetime.fromtimestamp(current.timestamp_ms / 1000, UTC),
        rows=sum(counts),
        files=files.num_rows,
        bytes=sum(files["file_size_in_bytes"].to_pylist()),
        time_ranges=bounds,
        partitions=sorted(by_partition.items()),
    )


def catalog_properties(
    uri: str,
    warehouse: str,
    realm: str,
    region: str = "us-east-1",
    endpoint: str | None = None,
    path_style: bool = False,
) -> dict[str, str]:
    """PyIceberg properties for Polaris's REST catalog (a token is added per call)."""
    properties = {
        "type": "rest",
        "uri": uri,
        "warehouse": warehouse,
        "header.X-Polaris-Realm": realm,
        # Storage credentials scoped to each table, from Polaris.
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "s3.region": region,
    }
    if endpoint:
        properties["s3.endpoint"] = endpoint
    if path_style:
        properties["s3.path-style-access"] = "true"
    return properties


log = logging.getLogger("control-plane.tables")

#: DuckDB errors that mean the query doesn't fit the data (not that reading failed).
QUERY_ERRORS = (
    duckdb.BinderException,
    duckdb.ConversionException,
    duckdb.InvalidInputException,
)
#: DuckDB's memory for one ``distinct``, within the control plane's own (it serves
#: requests on two workers).
DISTINCT_MEMORY_LIMIT = "512MB"


#: Deletes dropped tables' files, one table at a time, off the request.
_REMOVALS = ThreadPoolExecutor(max_workers=1, thread_name_prefix="drop-files")


#: Keys per S3 DeleteObjects request (S3's limit).
DELETE_BATCH = 1000
S3_SCHEMES = ("s3", "s3a", "s3n")


def _s3_client(properties: dict[str, str]):
    """An S3 client with a table's storage properties (its vended credentials)."""
    import boto3
    from botocore.config import Config

    path_style = properties.get("s3.path-style-access") == "true"
    return boto3.client(
        "s3",
        aws_access_key_id=properties.get("s3.access-key-id"),
        aws_secret_access_key=properties.get("s3.secret-access-key"),
        aws_session_token=properties.get("s3.session-token"),
        endpoint_url=properties.get("s3.endpoint"),
        region_name=properties.get("s3.region") or properties.get("client.region"),
        config=Config(s3={"addressing_style": "path" if path_style else "auto"}),
    )


def _delete_s3_prefix(client, bucket: str, prefix: str) -> int:
    """Delete every object under ``prefix`` (ending in ``/``); how many. Listed and
    deleted DELETE_BATCH at a time: the prefix itself is never looked up (a table's
    credentials reach the objects under its location, not the location), and no
    directory markers are made (PyArrow's ``delete_file`` adds one for a parent it
    empties)."""
    deleted = 0
    pages = client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, PaginationConfig={"PageSize": DELETE_BATCH}
    )
    for page in pages:
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if not keys:
            continue
        out = client.delete_objects(
            Bucket=bucket, Delete={"Objects": keys, "Quiet": True}
        )
        if out.get("Errors"):
            first = out["Errors"][0]
            raise OSError(
                f"{len(out['Errors'])} of {len(keys)} not deleted, e.g. {first.get('Key')}: "
                f"{first.get('Code')} {first.get('Message')}"
            )
        deleted += len(keys)
    return deleted


def _delete_tree(fs, path: str) -> int:
    """Delete everything under ``path`` with a PyArrow file system (a local
    warehouse); how many files."""
    infos = fs.get_file_info(
        FileSelector(f"{path}/", recursive=True, allow_not_found=True)
    )
    files = [i.path for i in infos if i.type == FileType.File]
    fs.delete_dir_contents(path, missing_dir_ok=True)
    return len(files)


def files_remover(table: Table) -> Callable[[], None]:
    """A function that deletes everything under ``table``'s location (data, metadata,
    files no snapshot keeps), with the table's credentials as they are now: the
    vended credentials outlast the table's catalog entry. Logged, not raised: files
    left behind are no table's, and an orphan sweep can take them."""
    location = table.metadata.location
    parsed = urlparse(location)
    parts = [p for p in parsed.path.split("/") if p]
    if len(parts) < 2 or (parsed.scheme in S3_SCHEMES and not parsed.netloc):
        # A table's location is <warehouse>/<namespace>/<table>: never a bucket's root.
        raise TableError(
            f"won't delete the files at {location}: not a table's location"
        )
    properties = dict(table.io.properties)
    if parsed.scheme in S3_SCHEMES:
        bucket, prefix = parsed.netloc, "/".join(parts) + "/"

        def delete() -> int:
            return _delete_s3_prefix(_s3_client(properties), bucket, prefix)

    else:
        io = (
            table.io
            if isinstance(table.io, PyArrowFileIO)
            else PyArrowFileIO(properties)
        )
        scheme, netloc, path = PyArrowFileIO.parse_location(location, io.properties)
        fs = io.fs_by_scheme(scheme, netloc)

        def delete() -> int:
            return _delete_tree(fs, path)

    def remove() -> None:
        started = time.monotonic()
        try:
            deleted = delete()
        except Exception:  # noqa: BLE001 - see above
            log.exception("couldn't delete the files of dropped table at %s", location)
            return
        log.info("deleted the %d files of dropped table at %s (%.1fs)", deleted,
                 location, time.monotonic() - started)  # fmt: skip

    return remove


class PolarisTables:
    """:class:`Tables` against Polaris's Iceberg REST catalog."""

    def __init__(self, settings: Settings):
        self._properties = catalog_properties(
            f"{settings.polaris_url.rstrip('/')}/api/catalog",
            settings.polaris_catalog,
            settings.polaris_realm,
            settings.storage_region,
            settings.storage_endpoint,
            settings.storage_path_style,
        )
        self._distinct_threads = settings.distinct_threads

    @classmethod
    def at(cls, properties: dict[str, str]) -> "PolarisTables":
        """Tables at a catalog given by its properties (a job's, ADR-0016)."""
        tables = cls.__new__(cls)
        tables._properties = dict(properties)
        tables._distinct_threads = Settings.distinct_threads
        return tables

    def catalog(self, token: Token) -> Catalog:
        """The catalog as ``token``'s holder (a function: asked on every request)."""
        return self._catalog(token)

    def _catalog(self, token: Token) -> Catalog:
        if callable(token):
            auth = {"type": "custom", "impl": f"{__name__}.TokenAuth",
                    "custom": {"token": token}}  # fmt: skip
            return load_catalog("polaris", **self._properties, auth=auth)
        return load_catalog("polaris", **self._properties, token=token)

    def create_table(
        self,
        token: Token,
        namespace: str,
        name: str,
        columns: list[dict],
        key_columns: list[str] | None = None,
        layout: Layout | None = None,
    ) -> str:
        schema = iceberg_schema(columns, key_columns)
        layout = layout or Layout()
        try:
            table = self._catalog(token).create_table(
                (namespace, name),
                schema=schema,
                partition_spec=wh.partition_spec(schema, layout.partition),
                sort_order=wh.sort_order(schema, layout.sort),
                properties=table_properties(layout),
            )
        except (ForbiddenError, UnauthorizedError) as exc:
            raise TableForbidden(str(exc)) from exc
        except NoSuchNamespaceError as exc:
            raise NamespaceMissing(str(exc)) from exc
        except TableAlreadyExistsError as exc:
            raise TableExists(str(exc)) from exc
        except Exception as exc:  # network, server errors
            raise TableError(str(exc)) from exc
        return table.metadata.location

    def write(
        self,
        token: Token,
        namespace: str,
        name: str,
        data: pa.Table,
        mode: WriteMode,
        overwrite_filter: BooleanExpression | None = None,
        properties: dict[str, str] | None = None,
    ) -> WriteResult:
        try:
            table = self._catalog(token).load_table((namespace, name))
            changed = {
                k: v
                for k, v in (properties or {}).items()
                if table.properties.get(k) != v
            }
            if mode == "upsert":  # on the table's identifier fields
                if changed:
                    raise TableError("upsert can't set table properties")
                if not wh.key_columns(table):
                    raise TableError("upsert needs a table with key columns")
                wh.upsert(table, data)
            else:
                # One commit: the properties first, so the write uses them.
                with table.transaction() as tx:
                    if changed:
                        tx.set_properties(changed)
                    if mode == "append":
                        tx.append(data)
                    else:
                        tx.overwrite(
                            data, overwrite_filter=overwrite_filter or AlwaysTrue()
                        )
            snapshot = table.current_snapshot()
        except NoSuchTableError as exc:
            raise TableMissing(str(exc)) from exc
        except (ForbiddenError, UnauthorizedError) as exc:
            raise TableForbidden(str(exc)) from exc
        except CommitFailedException as exc:
            raise WriteConflict(str(exc)) from exc
        except Exception as exc:
            raise TableError(str(exc)) from exc
        return WriteResult(snapshot.snapshot_id if snapshot else None)

    def insert_missing(
        self, token: Token, namespace: str, name: str, data: pa.Table
    ) -> int:
        return self._guard(
            lambda: wh.insert_missing(
                self._catalog(token).load_table((namespace, name)), data
            )
        )

    def merge(
        self,
        token: Token,
        namespace: str,
        name: str,
        data: pa.Table,
        key_columns: list[str],
        provided: list[str],
    ) -> WriteResult:
        def run() -> WriteResult:
            table = self._catalog(token).load_table((namespace, name))
            return WriteResult(wh.merge(table, data, key_columns, provided))

        return self._guard(run)

    def _scan(self, token, namespace, name, columns, row_filter, snapshot_id, limit):
        table = self._catalog(token).load_table((namespace, name))
        if snapshot_id is None:
            current = table.current_snapshot()
            snapshot_id = current.snapshot_id if current else None
        elif table.snapshot_by_id(snapshot_id) is None:
            raise SnapshotGone(f"snapshot {snapshot_id} no longer exists")
        if snapshot_id is None:  # no data yet
            return table, None, None
        scan = table.scan(
            row_filter=row_filter or AlwaysTrue(),
            selected_fields=columns or ("*",),
            snapshot_id=snapshot_id,
            limit=limit,
        )
        return table, snapshot_id, scan

    def _guard(self, call: Callable[[], T]) -> T:
        try:
            return call()
        except TableError:
            raise
        except NoSuchTableError as exc:
            raise TableMissing(str(exc)) from exc
        except (ForbiddenError, UnauthorizedError) as exc:
            raise TableForbidden(str(exc)) from exc
        except CommitFailedException as exc:
            raise WriteConflict(str(exc)) from exc
        except Exception as exc:
            raise TableError(str(exc)) from exc

    def read(
        self,
        token: Token,
        namespace: str,
        name: str,
        *,
        columns: tuple[str, ...] | None,
        row_filter: BooleanExpression | None,
        snapshot_id: int | None,
        limit: int | None,
        keep: Keep | None = None,
    ) -> ReadResult:
        def run() -> ReadResult:
            started = time.monotonic()
            table, snap, scan = self._scan(
                token, namespace, name, columns, row_filter, snapshot_id,
                limit if keep is None else None,
            )  # fmt: skip
            if scan is None:
                schema = table.schema().as_arrow()
                if columns:
                    schema = pa.schema([schema.field(c) for c in columns])
                return ReadResult(schema.empty_table(), None)
            if keep is None:
                rows = scan.to_arrow()
            else:
                rows = _kept(scan.to_arrow_batch_reader(), keep, limit)
            log.info(
                "read %s.%s: %d rows (limit %s); filter %.300s%s; %.1fs",
                namespace, name, rows.num_rows, limit, str(row_filter),
                " and more" if keep is not None else "", time.monotonic() - started,
            )  # fmt: skip
            return ReadResult(rows, snap)

        return self._guard(run)

    def count(
        self,
        token: Token,
        namespace: str,
        name: str,
        row_filter: BooleanExpression | None,
        snapshot_id: int | None,
        keep: Keep | None = None,
    ) -> int:
        def run() -> int:
            _, _, scan = self._scan(
                token, namespace, name, None, row_filter, snapshot_id, None
            )
            if scan is None:
                return 0
            if keep is None:
                return scan.count()
            return sum(
                keep(pa.Table.from_batches([b])).num_rows
                for b in scan.to_arrow_batch_reader()
            )

        return self._guard(run)

    def existing_keys(
        self, token: Token, namespace: str, name: str, column: str, values: list[str]
    ) -> set[str]:
        def run() -> set[str]:
            table = self._catalog(token).load_table((namespace, name))
            if table.current_snapshot() is None:
                return set()
            wanted = set(values)
            # A few keys: filter the scan by them. Many: read the column once.
            row_filter = (
                In(column, wanted) if len(wanted) <= _IN_FILTER_MAX else AlwaysTrue()
            )
            found = table.scan(row_filter=row_filter, selected_fields=(column,))
            present = set(pc.unique(found.to_arrow()[column]).to_pylist())
            return present & wanted

        return self._guard(run)

    def has_snapshot(
        self, token: Token, namespace: str, name: str, snapshot_id: int
    ) -> bool:
        def run() -> bool:
            table = self._catalog(token).load_table((namespace, name))
            return table.snapshot_by_id(snapshot_id) is not None

        return self._guard(run)

    def current_snapshot(self, token: Token, namespace: str, name: str) -> int | None:
        def run() -> int | None:
            current = (
                self._catalog(token).load_table((namespace, name)).current_snapshot()
            )
            return None if current is None else current.snapshot_id

        return self._guard(run)

    def coverage(self, token: Token, namespace: str, name: str) -> Coverage:
        return self._guard(
            lambda: table_coverage(self._catalog(token).load_table((namespace, name)))
        )

    def distinct(
        self,
        token: Token,
        namespace: str,
        name: str,
        *,
        columns: tuple[str, ...],
        where: str | None,
        compiled: "Filter | None",
        snapshot_id: int | None,
    ) -> ReadResult:
        """PyIceberg plans the files the filter can match; DuckDB groups their rows,
        reading only the columns it needs, so only the combinations reach Python. A
        table with delete files is read by PyIceberg (which applies them) instead."""

        def run() -> ReadResult:
            started = time.monotonic()
            pushdown = compiled.pushdown if compiled is not None else None
            table, snap, scan = self._scan(
                token, namespace, name, None, pushdown, snapshot_id, None
            )
            loaded = time.monotonic()
            tasks = [] if scan is None else list(scan.plan_files())
            planned = time.monotonic()
            if not tasks:
                schema = table.schema().as_arrow()
                fields = [*(schema.field(c) for c in columns), (COUNT, pa.int64())]
                return ReadResult(pa.schema(fields).empty_table(), snap)
            con = connection(DISTINCT_MEMORY_LIMIT, self._distinct_threads)
            try:
                if any(t.delete_files for t in tasks):
                    rest = compiled.residual_columns if compiled is not None else ()
                    rows = table.scan(
                        row_filter=pushdown or AlwaysTrue(),
                        selected_fields=tuple(dict.fromkeys([*columns, *rest])),
                        snapshot_id=snap,
                    ).to_arrow()
                    con.register("__rows", compiled.apply(rows) if compiled else rows)
                    return ReadResult(group_counts(con, "__rows", columns), snap)
                p = self._properties
                s3_secret(
                    con,
                    table,
                    p.get("s3.region", "us-east-1"),
                    p.get("s3.endpoint"),
                    p.get("s3.path-style-access") == "true",
                )
                source = parquet_source([t.file.file_path for t in tasks])
                grouped = group_counts(con, source, columns, where)
                log.info(
                    "distinct %s.%s %s: %d files, %.1f MB, %d rows -> %d combinations;"
                    " load %.1fs, plan %.1fs, DuckDB %.1fs", namespace, name,
                    ",".join(columns), len(tasks),
                    sum(t.file.file_size_in_bytes for t in tasks) / 1e6,
                    sum(t.file.record_count for t in tasks), grouped.num_rows,
                    loaded - started, planned - loaded, time.monotonic() - planned,
                )  # fmt: skip
                return ReadResult(grouped, snap)
            finally:
                con.close()

        try:
            return self._guard(run)
        except TableError as exc:
            # A filter DuckDB can't apply to these columns (e.g. text against a
            # number) is the caller's to fix, not the catalog's.
            if isinstance(exc.__cause__, QUERY_ERRORS):
                raise DataMismatch(str(exc.__cause__)) from exc.__cause__
            raise

    def write_file(
        self, token: Token, namespace: str, name: str, data: pa.Table, file_name: str
    ) -> str:
        return self._guard(
            lambda: wh.write_file(
                self._catalog(token).load_table((namespace, name)), data, file_name
            )
        )

    def commit_files(
        self,
        token: Token,
        namespace: str,
        name: str,
        paths: list[str],
        overwrite_filter: BooleanExpression | None = None,
    ) -> WriteResult:
        def run() -> WriteResult:
            table = self._catalog(token).load_table((namespace, name))
            return WriteResult(wh.commit_files(table, paths, overwrite_filter))

        return self._guard(run)

    def delete_files(self, token: Token, namespace: str, name: str, paths: list[str]):
        def run() -> None:
            table = self._catalog(token).load_table((namespace, name))
            for path in paths:
                table.io.delete(path)

        return self._guard(run)

    def drop_table(self, token: Token, namespace: str, name: str) -> None:
        """Drop the catalog's entry without purging (Polaris's purge queues a cleanup
        task per manifest, which can starve its request threads: #274), then delete
        the table's files here, in the background, with the storage credentials
        Polaris vended for the table before it was dropped."""
        try:
            catalog = self._catalog(token)
            table = catalog.load_table((namespace, name))
            remove = files_remover(table)
            catalog.drop_table((namespace, name))
        except NoSuchTableError:
            return
        except (ForbiddenError, UnauthorizedError) as exc:
            raise TableForbidden(str(exc)) from exc
        except Exception as exc:
            raise TableError(str(exc)) from exc
        _REMOVALS.submit(remove)


@lru_cache
def _kept(batches: pa.RecordBatchReader, keep: Keep, limit: int | None) -> pa.Table:
    """The rows ``keep`` keeps of ``batches``, read until ``limit`` are kept."""
    parts, n = [], 0
    for batch in batches:
        rows = keep(pa.Table.from_batches([batch]))
        parts.append(rows)
        n += rows.num_rows
        if limit is not None and n >= limit:
            break
    if not parts:
        return batches.schema.empty_table()
    kept = pa.concat_tables(parts)
    return kept if limit is None else kept.slice(0, limit)


def get_tables() -> Tables | None:
    """Table I/O as the caller, or None when Polaris isn't configured."""
    settings = get_settings()
    if not settings.polaris_url:
        return None
    return PolarisTables(settings)
