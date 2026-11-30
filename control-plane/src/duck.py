"""DuckDB over a table's Parquet files: the S3 access it needs, and grouped counts.

Shared by the API (``distinct``) and run jobs (``src.jobs.reads``): PyIceberg plans
which files a read can match; DuckDB reads only the columns it needs from them.
"""

from __future__ import annotations

import hashlib

import duckdb
import pyarrow as pa
from pyiceberg.table import Table
from teehr_core.engine.connect import arrow_table, memory_connection
from teehr_core.spec.expressions import to_duckdb
from teehr_core.sql import lit, q

__all__ = ["COUNT", "connection", "group_counts", "parquet_source", "s3_secret"]

#: The count column :func:`group_counts` adds.
COUNT = "count_all"


def connection(
    memory_limit: str, threads: int | None = None
) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB in UTC, with S3 access (httpfs) loaded."""
    con = memory_connection()
    con.execute(f"SET TimeZone = 'UTC'; SET memory_limit = '{memory_limit}'")
    if threads:
        con.execute(f"SET threads = {int(threads)}")
    con.install_extension("httpfs")
    con.load_extension("httpfs")
    return con


def s3_secret(
    con: duckdb.DuckDBPyConnection,
    table: Table,
    region: str,
    endpoint: str | None = None,
    path_style: bool = False,
) -> None:
    """A DuckDB S3 secret for ``table``'s files, from the credentials Polaris vended
    for it (scoped to its location, so tables don't share one)."""
    p = table.io.properties
    options = [
        "TYPE s3",
        f"REGION {lit(p.get('s3.region') or p.get('client.region') or region)}",
        f"SCOPE {lit(table.metadata.location)}",
    ]
    if p.get("s3.access-key-id"):
        options += [
            f"KEY_ID {lit(p['s3.access-key-id'])}",
            f"SECRET {lit(p['s3.secret-access-key'])}",
        ]
        if p.get("s3.session-token"):
            options.append(f"SESSION_TOKEN {lit(p['s3.session-token'])}")
    endpoint = p.get("s3.endpoint") or endpoint
    if endpoint:
        host = endpoint.split("://", 1)[-1].rstrip("/")
        options += [
            f"ENDPOINT {lit(host)}",
            f"USE_SSL {'true' if endpoint.startswith('https') else 'false'}",
        ]
    if path_style or p.get("s3.path-style-access") == "true":
        options.append("URL_STYLE 'path'")
    name = "table_" + hashlib.sha256(table.metadata.location.encode()).hexdigest()[:16]
    con.execute(f"CREATE OR REPLACE SECRET {name} ({', '.join(options)})")


def parquet_source(paths: list[str]) -> str:
    """A ``FROM`` source reading ``paths`` (columns matched by name)."""
    return f"read_parquet([{', '.join(lit(p) for p in paths)}], union_by_name = true)"


def group_counts(
    con: duckdb.DuckDBPyConnection,
    source: str,
    columns: tuple[str, ...],
    where: str | None = None,
) -> pa.Table:
    """Each distinct combination of ``columns`` in ``source`` (a ``FROM`` item) among
    the rows ``where`` (the shared expression language) keeps, with its rows in
    :data:`COUNT`. Only the combinations leave DuckDB."""
    names = ", ".join(q(c) for c in columns)
    condition = f" WHERE {to_duckdb(where)}" if where else ""
    return arrow_table(
        con,
        f"SELECT {names}, count(*) AS {q(COUNT)} FROM {source}{condition} "
        f"GROUP BY {names}",
    )
