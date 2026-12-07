"""Reads through the API (Phase 2.3): pages pinned to a snapshot, JSON by default,
Arrow / Parquet on request - the same contract as VeriRace's reads."""

import dataclasses
import io
import math
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.config import get_settings
from src.main import app
from src.tables import ReadResult, SnapshotGone, TableForbidden
from tests.conftest import auth
from tests.test_datasets import ALICE, BOB, add_member, register  # noqa: F401
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)

ARROW = "application/vnd.apache.arrow.stream"
PARQUET = "application/vnd.apache.parquet"
COLUMNS = [
    {"name": "location_id", "type": "string", "required": True},
    {"name": "value_time", "type": "timestamptz", "required": True},
    {"name": "value", "type": "float64"},
    {"name": "blob", "type": "binary"},
]
URL = "/v1/projects/flood/datasets/obs/data"


def make_rows(n, start=0):
    base = datetime(2026, 1, 1, tzinfo=UTC)
    return pa.table(
        {
            "location_id": [f"g{i}" for i in range(start, start + n)],
            "value_time": pa.array(
                [base + timedelta(hours=i) for i in range(start, start + n)],
                pa.timestamp("us", tz="UTC"),
            ),
            "value": [float(i) for i in range(start, start + n)],
            "blob": [b"\x00\x01"] * n,
        }
    )


def fake_distinct(table, columns, where):
    """What ``Tables.distinct`` gives over ``table``: the real query, in DuckDB."""
    from teehr_core.engine.connect import memory_connection

    from src.duck import group_counts

    con = memory_connection()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("__rows", table)
        return group_counts(con, "__rows", tuple(columns), where)
    finally:
        con.close()


class Snapshots:
    """Fake table storage with one table per snapshot, like Iceberg."""

    def __init__(self, fake):
        self.fake = fake
        self.by_snapshot: dict[int, pa.Table] = {}
        self.current: int | None = None
        self.reads: list[dict] = []
        self.fail_with: Exception | None = None
        fake.read = self.read
        fake.count = self.count
        fake.current_snapshot = lambda token, ns, name: self.current
        fake.distinct = self.distinct

    def commit(self, table):
        snapshot = (self.current or 100) + 1
        self.by_snapshot[snapshot] = table
        self.current = snapshot
        return snapshot

    def read(
        self, token, ns, name, *, columns, row_filter, snapshot_id, limit, keep=None
    ):
        self.reads.append(
            {
                "columns": columns,
                "filter": row_filter,
                "snapshot": snapshot_id,
                "limit": limit,
                "keep": keep,
            }
        )
        if self.fail_with:
            raise self.fail_with
        snap = snapshot_id if snapshot_id is not None else self.current
        if snap is None:
            return ReadResult(
                pa.schema([("location_id", pa.string())]).empty_table(), None
            )
        if snap not in self.by_snapshot:
            raise SnapshotGone("expired")
        data = self.by_snapshot[snap]
        if columns:
            data = data.select(list(columns))
        if keep is not None:
            data = keep(data)
        return ReadResult(data.slice(0, limit), snap)

    def count(self, token, ns, name, row_filter, snapshot_id, keep=None):
        data = self.by_snapshot[snapshot_id]
        return (keep(data) if keep is not None else data).num_rows

    def distinct(self, token, ns, name, *, columns, where, compiled, snapshot_id):
        self.reads.append(
            {"distinct": columns, "where": where, "snapshot": snapshot_id}
        )
        if self.fail_with:
            raise self.fail_with
        snap = snapshot_id if snapshot_id is not None else self.current
        if snap not in self.by_snapshot:
            raise SnapshotGone("expired")
        return ReadResult(fake_distinct(self.by_snapshot[snap], columns, where), snap)


@pytest.fixture
def lake(client, tables):  # noqa: F811
    assert register(client, columns=COLUMNS).status_code == 201
    return Snapshots(tables)


def read(client, headers=ALICE, accept=None, **params):
    h = {**headers, **({"Accept": accept} if accept else {})}
    return client.get(URL, headers=h, params=params)


def test_json_pages_follow_the_cursor_to_the_end(client, lake):
    lake.commit(make_rows(25))
    seen, cursor, pages = [], None, 0
    while True:
        resp = read(client, limit=10, **({"cursor": cursor} if cursor else {}))
        assert resp.status_code == 200
        body = resp.json()
        seen += [r["location_id"] for r in body["rows"]]
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert pages == 3
    assert seen == [f"g{i}" for i in range(25)]
    # Each page asked for one row more than it returns, to know if there's more.
    assert [r["limit"] for r in lake.reads] == [11, 21, 31]


def test_cursor_pins_the_snapshot_while_writes_land(client, lake):
    first = lake.commit(make_rows(4))
    resp = read(client, limit=2)
    assert resp.headers["x-snapshot-id"] == str(first)
    lake.commit(make_rows(100, start=1000))  # a write lands mid-read
    page2 = read(client, limit=2, cursor=resp.json()["next_cursor"])
    assert [r["location_id"] for r in page2.json()["rows"]] == ["g2", "g3"]
    assert page2.headers["x-snapshot-id"] == str(first)
    assert page2.json()["next_cursor"] is None


def test_json_values(client, lake):
    lake.commit(make_rows(1).set_column(2, "value", pa.array([math.nan])))
    row = read(client).json()["rows"][0]
    assert row["value_time"] == "2026-01-01T00:00:00+00:00"
    assert row["value"] is None  # NaN isn't JSON
    assert row["blob"] == "AAE="  # base64


@pytest.mark.parametrize("accept", [ARROW, PARQUET])
def test_binary_formats_put_paging_in_headers(client, lake, accept):
    snap = lake.commit(make_rows(5))
    resp = read(client, accept=accept, limit=2, count="true")
    assert resp.status_code == 200
    assert resp.headers["content-type"] == accept
    assert resp.headers["x-snapshot-id"] == str(snap)
    assert resp.headers["x-total-rows"] == "5"
    assert "x-next-cursor" in resp.headers
    if accept == ARROW:
        table = pa.ipc.open_stream(pa.BufferReader(resp.content)).read_all()
    else:
        table = pq.read_table(io.BytesIO(resp.content))
    assert table.column("location_id").to_pylist() == ["g0", "g1"]
    assert str(table.schema.field("value_time").type) == "timestamp[us, tz=UTC]"


def test_columns_and_filter_reach_the_scan(client, lake):
    lake.commit(make_rows(3))
    resp = read(client, columns="value, location_id", filter="location_id = 'g1'")
    assert resp.status_code == 200
    assert list(resp.json()["rows"][0]) == ["value", "location_id"]
    assert lake.reads[-1]["columns"] == ("value", "location_id")
    assert "g1" in repr(lake.reads[-1]["filter"])


def test_count_in_json(client, lake):
    lake.commit(make_rows(7))
    assert read(client, count="true", limit=2).json()["total"] == 7
    assert "total" not in read(client, limit=2).json()


def test_empty_dataset(client, lake):
    resp = read(client)
    assert resp.status_code == 200
    assert resp.json() == {"rows": [], "next_cursor": None}
    assert "x-snapshot-id" not in resp.headers


def test_page_caps_differ_by_format(client, lake):
    small = dataclasses.replace(
        app.dependency_overrides[get_settings](),
        max_page_rows_json=10,
        max_page_rows_binary=100,
    )
    app.dependency_overrides[get_settings] = lambda: small
    lake.commit(make_rows(1))
    assert read(client, limit=11).status_code == 400
    assert read(client, limit=11, accept=ARROW).status_code == 200


@pytest.mark.parametrize("cursor", ["garbage", "eyJzIjoxfQ"])
def test_bad_cursor_is_400(client, lake, cursor):
    lake.commit(make_rows(3))
    assert read(client, cursor=cursor).status_code == 400


def test_cursor_from_another_query_is_400(client, lake):
    lake.commit(make_rows(5))
    cursor = read(client, limit=2).json()["next_cursor"]
    resp = read(client, limit=2, cursor=cursor, filter="location_id = 'g1'")
    assert resp.status_code == 400
    assert "different filter or columns" in resp.json()["detail"]


def test_expired_snapshot_is_410(client, lake):
    snap = lake.commit(make_rows(5))
    cursor = read(client, limit=2).json()["next_cursor"]
    del lake.by_snapshot[snap]  # expired by maintenance
    assert read(client, limit=2, cursor=cursor).status_code == 410


@pytest.mark.parametrize(
    "params, status",
    [({"columns": "nope"}, 422), ({"filter": "nope = 1"}, 422), ({"limit": 0}, 422)],
)
def test_bad_parameters(client, lake, params, status):
    assert read(client, **params).status_code == status


def test_readers_read_non_members_dont(client, lake):
    lake.commit(make_rows(2))
    add_member(client, "bob", "read")
    assert read(client, headers=BOB).status_code == 200
    assert read(client, headers=auth("carol")).status_code == 404


def test_stale_token_gets_the_refresh_code(client, lake):
    lake.fail_with = TableForbidden("no activated role")
    resp = read(client)
    assert resp.status_code == 403
    assert resp.json()["code"] == "token_refresh_required"


def test_read_stats_add_up_every_pods_reads_against_the_files_planned():
    from types import SimpleNamespace

    from src.jobs.reads import CatalogAccess, Warehouse, count_delta

    def task(path, size):
        return SimpleNamespace(
            file=SimpleNamespace(file_path=path, file_size_in_bytes=size)
        )

    wh = Warehouse(
        CatalogAccess("http://polaris/api/catalog", "w", "teehr"), lambda: "t"
    )
    try:
        wh._plans[("p.fcst", None)] = [task("s3://a", 10), task("s3://b", 20),
                                       task("s3://c", 5)]  # fmt: skip
        before = wh.counts()
        wh._tally("p.fcst", [task("s3://a", 10), task("s3://b", 20)])  # a shard
        wh._tally("p.obs", [])
        shard = count_delta(before, wh.counts())
        assert shard == {"p.fcst": {"reads": 1, "file_reads": 2, "row_group_reads": 0,
                                    "file_bytes": 30, "bytes_read": 30},
                         "p.obs": {"reads": 1, "file_reads": 0, "row_group_reads": 0,
                                   "file_bytes": 0, "bytes_read": 0}}  # fmt: skip
        # Another pod's shard read c; this pod's stats add it.
        other = {"p.fcst": {"reads": 1, "file_reads": 1, "row_group_reads": 2,
                            "file_bytes": 5, "bytes_read": 3}}  # fmt: skip
        stats = wh.read_stats([other, None])
        assert stats["p.fcst"] == {"reads": 2, "file_reads": 3, "row_group_reads": 2,
                                   "file_bytes": 35, "bytes_read": 33, "files": 3}  # fmt: skip
        assert stats["p.obs"]["files"] == 0
    finally:
        wh.close()


@pytest.fixture
def iceberg(tmp_path):
    """A warehouse over a local Iceberg catalog: ``p.fcst`` in three files, one per
    key range (a*, b*, c*), so a read's keys can rule files out by their bounds."""
    from pyiceberg.catalog.sql import SqlCatalog

    from src.jobs.reads import CatalogAccess, Warehouse

    catalog = SqlCatalog(
        "t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}/w"
    )
    catalog.create_namespace("p")
    base = datetime(2024, 1, 1, tzinfo=UTC)
    schema = pa.schema(
        [("series_key", pa.string()), ("value_time", pa.timestamp("us", tz="UTC")),
         ("value", pa.float64())]
    )  # fmt: skip
    # A row group per series (24 rows each), three to a file.
    table = catalog.create_table(
        ("p", "fcst"), schema=schema,
        properties={"write.parquet.row-group-limit": "24"},
    )  # fmt: skip
    for prefix in "abc":
        table.append(pa.table({
            "series_key": [f"{prefix}{i}" for i in range(3) for _ in range(24)],
            "value_time": [base + timedelta(hours=h) for _ in range(3) for h in range(24)],
            "value": [float(h) for _ in range(3) for h in range(24)],
        }, schema=schema))  # fmt: skip
    wh = Warehouse(CatalogAccess("http://unused", "t", "teehr"), lambda: "token")
    wh._catalog, wh._catalog_token = catalog, "token"
    yield wh
    wh.close()


COLS = [{"name": "series_key", "type": "string"},
        {"name": "value_time", "type": "timestamptz"}]  # fmt: skip


def test_shard_reads_plan_once_and_read_only_files_that_can_hold_their_keys(iceberg):
    from src.jobs.reads import Read

    day = "value_time < '2024-01-01T12:00:00Z'"
    b = iceberg.read(Read("p", "fcst", COLS, day, keys=["b1", "b2"]))
    assert sorted(set(b["series_key"].to_pylist())) == ["b1", "b2"]
    assert b.num_rows == 2 * 12
    iceberg.read(Read("p", "fcst", COLS, day, keys=["a0", "c2"]))
    assert iceberg.read(Read("p", "fcst", COLS, day, keys=["zz"])).num_rows == 0

    assert len(iceberg._plans) == 1  # one plan for the table and filter
    stats = iceberg.read_stats()["p.fcst"]
    assert {k: stats[k] for k in ("reads", "files", "file_reads")} == {
        "reads": 3, "files": 3, "file_reads": 1 + 2 + 0,
    }  # fmt: skip
    # Row groups: the series asked for only (b1, b2; a0; c2), of 9.
    assert stats["row_group_reads"] == 4
    assert 0 < stats["bytes_read"] < stats["file_bytes"]


def test_count_is_the_rows_a_read_keeps_not_its_files(iceberg):
    from src.jobs.reads import Read

    day = "value_time < '2024-01-01T12:00:00Z'"
    assert iceberg.rows(Read("p", "fcst", COLS, day)) == 3 * 3 * 24  # whole files
    assert iceberg.count(Read("p", "fcst", COLS, day)) == 3 * 3 * 12
    assert iceberg.count(Read("p", "fcst", COLS, day, keys=["a1", "c0"])) == 2 * 12


def test_keys_are_the_series_a_read_keeps(iceberg):
    from src.jobs.reads import Read

    day = "value_time < '2024-01-01T12:00:00Z'"
    every = iceberg.keys(Read("p", "fcst", COLS, day))
    assert len(every) == 3 * 3
    assert iceberg.keys(Read("p", "fcst", COLS, "series_key IN ('a1', 'c0')")) == {
        "a1",
        "c0",
    }
    assert iceberg.keys(Read("p", "fcst", COLS, day, keys=["b2", "zz"])) == {"b2"}
    assert iceberg.keys(Read("p", "fcst", COLS, "series_key = 'zz'")) == set()


def test_new_tables_get_the_layout_defaults_and_writes_follow_them(
    tmp_path, monkeypatch
):
    import pyarrow.parquet as pq

    from src import tables as t

    monkeypatch.setitem(t.LAYOUT_DEFAULTS, "write.parquet.row-group-limit", "10")
    tables = t.PolarisTables.at({
        "type": "sql", "uri": f"sqlite:///{tmp_path}/c.db",
        "warehouse": f"file://{tmp_path}/w",
    })  # fmt: skip
    tables._catalog("token").create_namespace("p")
    columns = [{"name": "series_key", "type": "string"}, {"name": "v", "type": "int64"}]
    layout = t.Layout(sort=("series_key",), properties={"teehr.type": "x"})
    tables.create_table("token", "p", "x", columns, None, layout)

    table = tables._catalog("token").load_table(("p", "x"))
    assert table.properties["teehr.type"] == "x"
    for key, value in t.LAYOUT_DEFAULTS.items():
        assert table.properties[key] == value
    data = pa.table({"series_key": [f"s{i:02d}" for i in range(25)],
                     "v": pa.array(range(25), pa.int64())})  # fmt: skip
    tables.write("token", "p", "x", data, "append")
    files = [f.file.file_path for f in table.refresh().scan().plan_files()]
    groups = sum(
        pq.ParquetFile(f.removeprefix("file://")).num_row_groups for f in files
    )
    assert groups == 3  # 25 rows at 10 a row group


def test_shard_files_are_committed_once_replacing_what_the_filter_keeps(tmp_path):
    import os

    from pyiceberg.expressions import EqualTo

    from src import tables as t

    tables = t.PolarisTables.at({
        "type": "sql", "uri": f"sqlite:///{tmp_path}/c.db",
        "warehouse": f"file://{tmp_path}/w",
    })  # fmt: skip
    tables._catalog("token").create_namespace("p")
    columns = [{"name": "month", "type": "string"}, {"name": "v", "type": "int64"}]
    tables.create_table("token", "p", "pairs", columns, None, t.Layout())

    def rows(month, *values):
        return pa.table({"month": [month] * len(values),
                         "v": pa.array(values, pa.int64())})  # fmt: skip

    tables.write("token", "p", "pairs", rows("jan", 1, 2), "append")
    tables.write("token", "p", "pairs", rows("feb", 3), "append")
    before = tables._catalog("token").load_table(("p", "pairs")).current_snapshot()

    # Two shards' files for February; nothing is in the table until the commit.
    paths = [
        tables.write_file("token", "p", "pairs", rows("feb", 30), "run-x/shard-1.parquet"),
        tables.write_file("token", "p", "pairs", rows("feb", 31), "run-x/shard-2.parquet"),
    ]  # fmt: skip
    table = tables._catalog("token").load_table(("p", "pairs"))
    assert table.current_snapshot().snapshot_id == before.snapshot_id
    result = tables.commit_files("token", "p", "pairs", paths, EqualTo("month", "feb"))

    table = table.refresh()
    assert table.current_snapshot().snapshot_id == result.snapshot_id
    got = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["v"])
    assert [(r["month"], r["v"]) for r in got] == [
        ("jan", 1), ("jan", 2), ("feb", 30), ("feb", 31)
    ]  # fmt: skip

    # A file that won't be committed is deleted.
    stray = tables.write_file("token", "p", "pairs", rows("feb", 9), "run-y/s.parquet")
    tables.delete_files("token", "p", "pairs", [stray])
    assert not os.path.exists(stray.removeprefix("file://"))


DISTINCT = "/v1/projects/flood/datasets/obs/distinct"


def distinct_rows():
    base = datetime(2026, 1, 1, tzinfo=UTC)
    ids = ["b", "a", "b", "a", "b"]
    values = [1.0, None, 1.0, 2.0, None]
    return pa.table(
        {
            "location_id": ids,
            "value_time": pa.array(
                [base + timedelta(hours=h) for h in (0, 0, 1, 24, 24)],
                pa.timestamp("us", tz="UTC"),
            ),
            "value": pa.array(values, pa.float64()),
            "blob": [b"\x00"] * 5,
        }
    )


def test_distinct_lists_each_combination_with_its_rows(client, lake):
    lake.commit(distinct_rows())
    one = client.get(DISTINCT, params={"columns": "location_id"}, headers=ALICE)
    assert one.status_code == 200, one.text
    body = one.json()
    assert body["columns"] == ["location_id"]
    assert body["values"] == [["a"], ["b"]]
    assert body["counts"] == [2, 3]
    assert body["snapshot_id"] == lake.current
    # Several columns: their combinations, in order, nulls last.
    two = client.get(
        DISTINCT, params={"columns": "location_id,value"}, headers=ALICE
    ).json()
    assert two["values"] == [["a", 2.0], ["a", None], ["b", 1.0], ["b", None]]
    assert two["counts"] == [1, 1, 2, 1]
    # The columns asked for are what's grouped.
    assert lake.reads[-1]["distinct"] == ("location_id", "value")


def test_distinct_counts_only_the_rows_the_filter_keeps(client, lake):
    lake.commit(distinct_rows())
    resp = client.get(
        DISTINCT,
        params={"columns": "location_id", "filter": "hour(value_time) = 1"},
        headers=ALICE,
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["values"] == [["b"]]
    assert resp.json()["counts"] == [1]
    assert lake.reads[-1]["distinct"] == ("location_id",)
    assert lake.reads[-1]["where"] == "hour(value_time) = 1"


@pytest.mark.parametrize(
    ("params", "why"),
    [
        ({"columns": "blob"}, "can't list distinct values of blob"),
        ({"columns": "nope"}, "unknown columns: nope"),
        ({"columns": ","}, "name at least one"),
        ({"columns": "location_id", "filter": "log(value) > 1"}, "use ln, log10"),
    ],
)
def test_distinct_refuses_what_it_cant_list(client, lake, params, why):
    lake.commit(distinct_rows())
    resp = client.get(DISTINCT, params=params, headers=ALICE)
    assert resp.status_code == 422
    assert why in resp.text


def test_distinct_has_a_cap(client, lake):
    small = dataclasses.replace(
        app.dependency_overrides[get_settings](), max_page_rows_json=1
    )
    app.dependency_overrides[get_settings] = lambda: small
    lake.commit(distinct_rows())
    resp = client.get(DISTINCT, params={"columns": "location_id"}, headers=ALICE)
    assert resp.status_code == 422
    assert "more than 1 distinct" in resp.text


def test_distinct_is_for_readers(client, lake):
    lake.commit(distinct_rows())
    add_member(client, "bob", "read")
    params = {"columns": "location_id"}
    assert client.get(DISTINCT, params=params, headers=BOB).status_code == 200
    assert client.get(DISTINCT, params=params, headers=auth("carol")).status_code == 404


def test_distinct_answers_are_kept_per_snapshot(client, lake):
    lake.commit(distinct_rows())
    params = {"columns": "location_id"}
    first = client.get(DISTINCT, params=params, headers=ALICE).json()
    assert lake.reads[-1]["snapshot"] == lake.current  # pinned to what it looked up
    reads = len(lake.reads)
    again = client.get(DISTINCT, params=params, headers=ALICE).json()
    assert again == first and len(lake.reads) == reads  # kept: no scan
    # A new snapshot is a new question.
    lake.commit(distinct_rows().slice(0, 1))
    newer = client.get(DISTINCT, params=params, headers=ALICE).json()
    assert len(lake.reads) == reads + 1
    assert newer["values"] == [["b"]] and newer["snapshot_id"] == lake.current
    # Still authorized each time.
    assert client.get(DISTINCT, params=params, headers=auth("carol")).status_code == 404


def polaris_over(iceberg):
    """``PolarisTables`` over the fixture's local catalog (its table registered in a
    catalog named as PolarisTables names its own)."""
    from pyiceberg.catalog.sql import SqlCatalog

    from src.tables import PolarisTables

    local = iceberg._catalog
    props = {"uri": local.properties["uri"], "warehouse": local.properties["warehouse"]}
    named = SqlCatalog("polaris", **props)
    named.create_namespace("p")
    named.register_table(
        ("p", "fcst"), local.load_table(("p", "fcst")).metadata_location
    )
    return named, PolarisTables.at({"type": "sql", **props})


def test_distinct_groups_the_planned_files_in_duckdb(iceberg):
    """The real ``Tables.distinct``: files planned by the filter's pushdown, grouped
    in DuckDB with the whole filter (functions too), the combinations only."""
    from pyiceberg.expressions import EqualTo

    from src.expressions import compile_filter

    catalog, tables = polaris_over(iceberg)
    cols = [*COLS, {"name": "value", "type": "float64"}]

    def distinct(columns, where=None, snapshot_id=None):
        compiled = compile_filter(where, cols) if where else None
        return tables.distinct("token", "p", "fcst", columns=columns, where=where,
                               compiled=compiled, snapshot_id=snapshot_id)  # fmt: skip

    every = distinct(("series_key",))
    assert (
        every.snapshot_id
        == catalog.load_table(("p", "fcst")).current_snapshot().snapshot_id
    )
    assert dict(zip(every.rows["series_key"].to_pylist(), every.rows["count_all"].to_pylist(),
                    strict=True)) == {f"{p}{i}": 24 for p in "abc" for i in range(3)}  # fmt: skip
    # The pushdown narrows the files; DuckDB applies the rest (hour()).
    some = distinct(
        ("series_key",), "series_key IN ('b1', 'c2') AND hour(value_time) < 6"
    )
    assert sorted(zip(some.rows["series_key"].to_pylist(), some.rows["count_all"].to_pylist(),
                      strict=True)) == [("b1", 6), ("c2", 6)]  # fmt: skip
    assert compile_filter("series_key = 'b1'", cols).pushdown == EqualTo(
        "series_key", "b1"
    )
    # Nothing matches: no rows, the columns' types kept.
    none = distinct(("series_key", "value"), "series_key = 'zz'")
    assert none.rows.num_rows == 0
    assert none.rows.schema.names == ["series_key", "value", "count_all"]


def test_reads_apply_the_rest_as_they_go_and_stop_at_the_limit(iceberg):
    """The real ``Tables.read`` and ``count`` with a filter the scan can't apply
    (hour()): it's applied batch by batch, in the scan's order, and a read stops
    once it has ``limit`` rows rather than reading the table."""
    from src.expressions import compile_filter

    _, tables = polaris_over(iceberg)
    compiled = compile_filter(
        "series_key IN ('a1', 'c2') AND hour(value_time) % 6 = 0", COLS
    )
    assert compiled.pushdown is not None and compiled.residual is not None

    def read(limit):
        return tables.read("token", "p", "fcst", columns=None,
                           row_filter=compiled.pushdown, snapshot_id=None,
                           limit=limit, keep=compiled.apply).rows  # fmt: skip

    every = read(None)  # in the scan's order (its files newest first)
    assert sorted(every["series_key"].to_pylist()) == ["a1"] * 4 + ["c2"] * 4
    hours = sorted(t.hour for t in every["value_time"].to_pylist())
    assert hours == [0, 0, 6, 6, 12, 12, 18, 18]
    assert read(5).to_pylist() == every.slice(0, 5).to_pylist()
    assert read(100).num_rows == 8
    count = tables.count("token", "p", "fcst", compiled.pushdown, None,
                         keep=compiled.apply)  # fmt: skip
    assert count == 8
    # Nothing kept: no rows, the columns kept.
    none = compile_filter("hour(value_time) = 99", COLS)
    empty = tables.read("token", "p", "fcst", columns=None, row_filter=None,
                        snapshot_id=None, limit=3, keep=none.apply).rows  # fmt: skip
    assert empty.num_rows == 0
    assert empty.schema.names == ["series_key", "value_time", "value"]


def test_distinct_filter_that_cant_apply_is_the_callers(iceberg):
    from src.tables import DataMismatch

    _, tables = polaris_over(iceberg)
    with pytest.raises(DataMismatch):
        tables.distinct("token", "p", "fcst", columns=("series_key",),
                        where="series_key > value_time", compiled=None,
                        snapshot_id=None)  # fmt: skip
