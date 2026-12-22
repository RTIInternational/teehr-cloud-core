"""A hydrograph's values: one series and its matching series in other datasets, over
a period, in one unit, thinned to at most so many points per dataset (as VeriRace's
``api/values.py``).

Datasets are the project's or ``public.<name>``, read as the caller. Secondary series
match the primary one through a crosswalk (``relation``, either way round) or a series
attribute both series tables have (``on_attribute``); without either, by key. Keys are
source IDs, so they match only within a location layer (or, with none, a series table),
as in evaluations.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy.orm import Session
from teehr_core.durations import parse_duration
from teehr_core.engine import PlanError, key_scope, relation_direction

from src.dashboard_spec import Values
from src.dataset_types import CROSSWALK, TIMESERIES
from src.domains import lookup, unit_symbol
from src.expressions import compile_filter
from src.models import Dataset, Project, Unit
from src.refs import Resolved, named, qualified, resolve
from src.tables import Tables, Token

#: The columns that tell a hydrograph's lines apart.
LINE_KEYS = ["series_key", "reference_time", "member"]
#: At most this many series match one key (a crosswalk can fan out).
MAX_MATCHES = 100

TIME = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema(
    [
        ("dataset", pa.string()),
        ("series_key", pa.string()),
        ("reference_time", TIME),
        ("member", pa.string()),
        ("value_time", TIME),
        ("value", pa.float64()),
    ]
)


class ValuesProblem(Exception):
    """The values can't be read as asked (a 4xx: ``status`` and why)."""

    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status


@dataclass(frozen=True)
class Hydrograph:
    rows: pa.Table
    unit: str | None
    #: Some dataset had more than ``max_points`` values: min and max per time bucket.
    thinned: bool


def _str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in(column: str, values: list[str]) -> str:
    return f"{column} IN ({', '.join(_str(v) for v in values)})"


def _when(t: datetime) -> str:
    return _str(t.isoformat())


def _dataset(session: Session, project: Project, ref: str, kinds: set[str]) -> Resolved:
    found = resolve(session, project, ref)
    if found is None:
        raise ValuesProblem(404, f"no dataset '{ref}'")
    if found.dataset.kind not in kinds:
        wanted = " or ".join(sorted(kinds))
        raise ValuesProblem(422, f"'{ref}' is a {found.dataset.kind}, not a {wanted}")
    return found


class _Reader:
    """Reads datasets' rows as the caller."""

    def __init__(self, tables: Tables, token: Token):
        self.tables, self.token = tables, token

    def rows(
        self,
        found: Resolved,
        columns: tuple[str, ...],
        where: str | None,
        limit: int | None = None,
        record: Dataset | None = None,
    ) -> pa.Table:
        record = record or found.dataset
        declared = record.columns or []
        compiled = compile_filter(where, declared) if where else None
        result = self.tables.read(
            self.token,
            found.project.name,
            record.name,
            columns=columns,
            row_filter=compiled.pushdown if compiled else None,
            snapshot_id=None,
            limit=limit,
        )
        return result.rows

    def distinct(self, found: Resolved, column: str, where: str) -> list:
        declared = found.dataset.columns or []
        result = self.tables.distinct(
            self.token,
            found.project.name,
            found.dataset.name,
            columns=(column,),
            where=where,
            compiled=compile_filter(where, declared),
            snapshot_id=None,
        )
        return [v for v in result.rows.column(column).to_pylist() if v is not None]


def _series_table(session: Session, found: Resolved) -> Resolved | None:
    name = (found.dataset.properties or {}).get("series_table")
    return resolve(session, found.project, name) if name else None


def _scope(found: Resolved, layer: str | None = None) -> str | None:
    """Where ``found``'s series keys are unique (a series' own ``layer``, else its
    dataset's), named across projects."""
    return key_scope(
        layer or named(found, "location_layer"), named(found, "series_table")
    )


def _matching(
    session: Session,
    reader: _Reader,
    v: Values,
    found: Resolved,
    anchor: Resolved,
    key: str,
    relation: Resolved | None,
) -> list[str]:
    """The series of ``found`` a hydrograph of ``key``, a series of ``anchor`` (the
    primary dataset, else the first), draws."""
    if found is anchor:
        return [key]
    if relation is not None:
        try:
            backwards = relation_direction(
                str(v.relation),
                named(relation, "left_series_table"),
                named(relation, "right_series_table"),
                named(anchor, "series_table"),
                [named(found, "series_table")],
            )
        except PlanError as exc:
            raise ValuesProblem(422, str(exc)) from None
        mine, theirs = (
            ("right_key", "left_key") if backwards else ("left_key", "right_key")
        )
        rows = reader.rows(
            relation, (theirs,), f"{mine} = {_str(key)}", limit=MAX_MATCHES
        )
        return sorted({str(k) for k in rows.column(theirs).to_pylist()})
    if v.on_attribute is None:
        scope = _own_scope(session, reader, anchor, key)
        same = scope is not None and scope == _own_scope(session, reader, found, key)
        return [key] if same else []
    attribute = str(v.on_attribute)
    mine = _series_table(session, anchor)
    theirs = _series_table(session, found)
    if mine is None or theirs is None:
        raise ValuesProblem(
            422, f"matching on '{attribute}' needs both datasets' series tables"
        )
    for table in (mine, theirs):
        if attribute not in {c["name"] for c in table.dataset.columns or []}:
            raise ValuesProblem(
                422, f"'{table.dataset.name}' has no attribute '{attribute}'"
            )
    keyed = attribute in ("series_key", "location_key")  # matched within a scope
    got = reader.rows(
        mine, _layered(mine, (attribute,), keyed), f"series_key = {_str(key)}", limit=1
    )
    if got.num_rows == 0 or got.column(attribute)[0].as_py() is None:
        return []
    shared = got.column(attribute)[0].as_py()
    literal = _str(str(shared)) if isinstance(shared, str) else repr(shared)
    rows = reader.rows(
        theirs, _layered(theirs, ("series_key",), keyed), f"{attribute} = {literal}",
        limit=MAX_MATCHES,
    )  # fmt: skip
    keys = rows.column("series_key").to_pylist()
    if keyed:
        scope = _scope(anchor, _layer(mine, got, 0))
        keys = [
            k for i, k in enumerate(keys)
            if scope is not None and _scope(found, _layer(theirs, rows, i)) == scope
        ]  # fmt: skip
    return sorted({str(k) for k in keys})


def _own_scope(
    session: Session, reader: _Reader, found: Resolved, key: str
) -> str | None:
    """Where series ``key`` of ``found`` is unique: its own layer, else its dataset's."""
    table = _series_table(session, found)
    if table is None:
        return _scope(found)
    rows = reader.rows(
        table,
        _layered(table, ("series_key",), True),
        f"series_key = {_str(key)}",
        limit=1,
    )
    return _scope(found, _layer(table, rows, 0) if rows.num_rows else None)


def _layered(table: Resolved, columns: tuple[str, ...], keyed: bool) -> tuple[str, ...]:
    """``columns``, with the series' own location layer when keys are matched and
    series table ``table`` has one."""
    if keyed and "location_layer" in {c["name"] for c in table.dataset.columns or []}:
        return (*columns, "location_layer")
    return columns


def _layer(table: Resolved, rows: pa.Table, i: int) -> str | None:
    """Row ``i``'s own location layer (series table ``table``'s), named across
    projects."""
    if "location_layer" not in rows.column_names:
        return None
    return qualified(table.project.name, rows.column("location_layer")[i].as_py())


def _latest(reader: _Reader, session: Session, found: Resolved, keys: list[str]):
    """The latest value_time of ``keys`` in ``found``: from its series inventory
    when it has one (a system project's), else from its rows."""
    inventory = (found.dataset.properties or {}).get("inventory")
    if inventory:
        kept = resolve(session, found.project, inventory)
        if kept is not None:
            rows = reader.rows(kept, ("last_value_time",), _in("series_key", keys))
            times = [t for t in rows.column(0).to_pylist() if t is not None]
            if times:
                return max(times)
    rows = reader.rows(found, ("value_time",), _in("series_key", keys))
    times = [t for t in rows.column(0).to_pylist() if t is not None]
    return max(times) if times else None


def _column(rows: pa.Table, name: str, kind: pa.DataType) -> pa.Array:
    """``rows``' column as ``kind``, or nulls when it has none (e.g. no members)."""
    if name in rows.column_names:
        return rows.column(name).cast(kind)
    return pa.nulls(rows.num_rows, kind)


def _conversion(
    session: Session, project: Project, stored: str | None, wanted: str
) -> tuple[float, float]:
    if stored == wanted:
        return 1.0, 0.0
    if not stored:
        raise ValuesProblem(422, "a dataset has no unit to convert from")
    source = lookup(session, Unit, stored, project.id)
    target = lookup(session, Unit, wanted, project.id)
    if target is None:
        raise ValuesProblem(422, f"unknown unit '{wanted}'")
    if source is None:
        raise ValuesProblem(422, f"the values' unit '{stored}' isn't defined here")
    if source.dimension != target.dimension:
        raise ValuesProblem(422, f"{wanted} isn't a unit of these values ({stored})")
    return (
        source.to_si / target.to_si,
        (source.offset - target.offset) / target.to_si,
    )


def at_most(rows: pa.Table, max_points: int) -> tuple[pa.Table, bool]:
    """``rows``, or each line's lowest and highest value per time bucket when there
    are more than ``max_points`` (so peaks and troughs stay)."""
    if rows.num_rows <= max_points:
        return rows, False
    span = pc.min_max(rows.column("value_time"))
    first, last = span["min"].as_py(), span["max"].as_py()
    lines = rows.group_by(LINE_KEYS).aggregate([]).num_rows
    buckets = max(1, max_points // (2 * max(lines, 1)))
    width = math.floor((last - first).total_seconds() / buckets) + 1
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("v", rows)
        group = ", ".join(LINE_KEYS)
        thinned = con.execute(
            f"""
            WITH agg AS (
                SELECT dataset, {group},
                    time_bucket(to_seconds(?), value_time, ?::TIMESTAMPTZ) AS bucket,
                    arg_min(value_time, value) AS t_lo, min(value) AS v_lo,
                    arg_max(value_time, value) AS t_hi, max(value) AS v_hi
                FROM v GROUP BY ALL
            )
            SELECT dataset, {group}, value_time, value FROM (
                SELECT dataset, {group}, t_lo AS value_time, v_lo AS value FROM agg
                UNION ALL
                SELECT dataset, {group}, t_hi, v_hi FROM agg WHERE t_hi <> t_lo
            ) WHERE value_time IS NOT NULL ORDER BY {group}, value_time
            """,
            [width, first.isoformat()],
        ).to_arrow_table()
    finally:
        con.close()
    return thinned.cast(SCHEMA), True


def hydrograph(
    session: Session,
    project: Project,
    tables: Tables,
    token: Token,
    v: Values,
    key: str,
    unit: str | None,
    max_points: int,
) -> Hydrograph:
    """One series and its matching series in other datasets, over the values'
    period (counted back from the primary series' latest value), forecasts as
    their latest ``issues``. Every value is in ``unit`` (default: the first
    dataset's); each dataset gives at most ``max_points`` rows."""
    refs = [*([v.primary] if v.primary else []), *v.secondary]
    found = [_dataset(session, project, r, {TIMESERIES}) for r in refs]
    relation = (
        _dataset(session, project, v.relation, {CROSSWALK}) if v.relation else None
    )
    reader = _Reader(tables, token)
    if unit:
        unit = unit_symbol(session, unit, project.id) or unit  # an alias: its symbol
    else:
        unit = (found[0].dataset.properties or {}).get("unit")
    keys = [_matching(session, reader, v, f, found[0], key, relation) for f in found]
    start, end = v.start, v.end
    if v.period and keys[0]:
        last = _latest(reader, session, found[0], keys[0])
        if last is not None:
            end, start = last, last - parse_duration(v.period)

    parts: list[pa.Table] = []
    thinned = False
    for ref, f, mine in zip(refs, found, keys, strict=True):
        if not mine:
            continue
        names = {c["name"] for c in f.dataset.columns or []}
        where = [_in("series_key", mine)]
        if "reference_time" in names:
            issues = sorted(
                reader.distinct(f, "reference_time", where[0]), reverse=True
            )[: v.issues]
            if not issues:
                continue
            where.append(_in("reference_time", [t.isoformat() for t in issues]))
        else:
            if start is not None:
                where.append(f"value_time >= {_when(start)}")
            if end is not None:
                where.append(f"value_time <= {_when(end)}")
        columns = tuple(
            c for c in ("series_key", "reference_time", "value_time", "member", "value")
            if c in names
        )  # fmt: skip
        rows = reader.rows(f, columns, " AND ".join(where))
        scale, offset = (
            _conversion(
                session, project, (f.dataset.properties or {}).get("unit"), unit
            )
            if unit
            else (1.0, 0.0)
        )
        n = rows.num_rows

        values = _column(rows, "value", pa.float64())
        if (scale, offset) != (1.0, 0.0):
            values = pc.add(pc.multiply(values, scale), offset)
        part = pa.Table.from_arrays(
            [
                pa.array([ref] * n, pa.string()),
                _column(rows, "series_key", pa.string()),
                _column(rows, "reference_time", TIME),
                _column(rows, "member", pa.string()),
                _column(rows, "value_time", TIME),
                values,
            ],
            schema=SCHEMA,
        )
        part, cut = at_most(part, max_points)
        thinned |= cut
        parts.append(part)
    rows = pa.concat_tables(parts) if parts else SCHEMA.empty_table()
    return Hydrograph(rows=rows, unit=unit, thinned=thinned)
