"""A dataset's coverage: what its table holds, from Iceberg metadata alone."""

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from src import tables as t
from src.tables import Coverage
from tests.conftest import auth
from tests.test_datasets import ALICE, BOB, add_member  # noqa: F401
from tests.test_datasets import tables as tables  # noqa: F401  (fixture)
from tests.test_reads import lake as lake  # noqa: F401  (fixture)

COLUMNS = [
    {"name": "series_key", "type": "string", "required": True},
    {"name": "value_time", "type": "timestamptz", "required": True},
    {"name": "reference_time", "type": "timestamptz"},
    {"name": "value", "type": "float64"},
]
TS = pa.timestamp("us", tz="UTC")
URL = "/v1/projects/flood/datasets/obs/coverage"


@pytest.fixture
def iceberg(tmp_path):
    tables = t.PolarisTables.at({
        "type": "sql", "uri": f"sqlite:///{tmp_path}/c.db",
        "warehouse": f"file://{tmp_path}/w",
    })  # fmt: skip
    tables._catalog("token").create_namespace("p")
    return tables


def rows(times, refs=None):
    n = len(times)
    return pa.table(
        {
            "series_key": [f"s{i % 2}" for i in range(n)],
            "value_time": pa.array(times, TS),
            "reference_time": pa.array(refs or [None] * n, TS),
            "value": [float(i) for i in range(n)],
        },
        schema=pa.schema(
            [
                pa.field("series_key", pa.string(), False),
                pa.field("value_time", TS, False),
                pa.field("reference_time", TS),
                pa.field("value", pa.float64()),
            ]
        ),
    )


def utc(*args):
    return datetime(*args, tzinfo=UTC)


def make(iceberg, partition):
    layout = t.Layout(partition=partition, sort=("series_key",))
    iceberg.create_table(
        "token", "p", "ts", COLUMNS, ["series_key", "value_time"], layout
    )


def test_an_empty_table_covers_nothing(iceberg):
    make(iceberg, ("value_time", "month"))
    got = iceberg.coverage("token", "p", "ts")
    assert (got.snapshot_id, got.rows, got.files, got.partitions) == (None, 0, 0, [])
    assert got.time_ranges == {
        "value_time": (None, None),
        "reference_time": (None, None),
    }


def test_rows_ranges_and_months_come_from_the_files(iceberg):
    make(iceberg, ("value_time", "month"))
    iceberg.write(
        "token", "p", "ts", rows([utc(2025, 1, 30), utc(2025, 2, 2)]), "append"
    )
    iceberg.write(
        "token", "p", "ts",
        rows([utc(2025, 2, 20, 6), utc(2025, 4, 1)], refs=[utc(2025, 2, 20), None]),
        "append",
    )  # fmt: skip
    got = iceberg.coverage("token", "p", "ts")
    assert got.rows == 4 and got.files >= 3 and got.bytes > 0
    assert got.snapshot_id == iceberg.current_snapshot("token", "p", "ts")
    assert got.updated_at is not None and got.updated_at.tzinfo is UTC
    # Partitions with no rows (2025-03) aren't listed.
    assert got.partitions == [("2025-01", 1), ("2025-02", 2), ("2025-04", 1)]
    assert got.time_ranges["value_time"] == (utc(2025, 1, 30), utc(2025, 4, 1))
    assert got.time_ranges["reference_time"] == (utc(2025, 2, 20), utc(2025, 2, 20))


def test_years_label_year_partitions_and_unpartitioned_tables_have_none(iceberg):
    make(iceberg, ("value_time", "year"))
    iceberg.write(
        "token", "p", "ts", rows([utc(1999, 6, 1), utc(2025, 1, 1)]), "append"
    )
    assert iceberg.coverage("token", "p", "ts").partitions == [("1999", 1), ("2025", 1)]

    iceberg.create_table("token", "p", "flat", COLUMNS, ["series_key", "value_time"])
    iceberg.write("token", "p", "flat", rows([utc(2025, 1, 1)]), "append")
    flat = iceberg.coverage("token", "p", "flat")
    assert flat.rows == 1 and flat.partitions == []


COVERAGE = Coverage(
    snapshot_id=101,
    updated_at=utc(2026, 12, 1, 12),
    rows=10,
    files=2,
    bytes=2048,
    time_ranges={
        "value_time": (utc(2025, 1, 1), utc(2025, 2, 3)),
        "blob": (None, None),
    },
    partitions=[("2025-01", 7), ("2025-02", 3)],
)


@pytest.fixture
def described(lake, tables):  # noqa: F811
    from tests.test_reads import make_rows

    lake.commit(make_rows(1))  # snapshot 101
    calls = []

    def coverage(token, ns, name):
        calls.append((ns, name))
        return COVERAGE

    tables.coverage = coverage
    return calls


def test_coverage_describes_the_dataset(client, described):
    resp = client.get(URL, headers=ALICE)
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "snapshot_id": 101,
        "updated_at": "2026-12-01T12:00:00Z",
        "rows": 10,
        "files": 2,
        "bytes": 2048,
        "time_ranges": {
            "value_time": {
                "first": "2025-01-01T00:00:00Z",
                "last": "2025-02-03T00:00:00Z",
            },
            "blob": {"first": None, "last": None},
        },
        "partitions": [
            {"partition": "2025-01", "rows": 7},
            {"partition": "2025-02", "rows": 3},
        ],
    }
    assert described == [("flood", "obs")]


def test_coverage_is_kept_per_snapshot(client, described, lake):  # noqa: F811
    first = client.get(URL, headers=ALICE).json()
    assert client.get(URL, headers=ALICE).json() == first
    assert len(described) == 1  # the snapshot's coverage was kept
    lake.commit(lake.by_snapshot[lake.current])  # a new snapshot: described again
    client.get(URL, headers=ALICE)
    assert len(described) == 2


def test_coverage_is_for_readers(client, described):
    add_member(client, "bob", "read")
    assert client.get(URL, headers=BOB).status_code == 200
    assert client.get(URL, headers=auth("carol")).status_code == 404
