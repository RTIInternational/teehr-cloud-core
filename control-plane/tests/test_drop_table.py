"""Dropping a table: the catalog entry without purging (#274), then its files, here."""

import os
from pathlib import Path

import pyarrow as pa
import pytest

from src import tables as t

COLUMNS = [
    {"name": "series_key", "type": "string", "required": True},
    {"name": "value", "type": "float64"},
]


class Inline:
    """Runs a removal at once, so a test sees it done."""

    def __init__(self):
        self.submitted = 0

    def submit(self, fn):
        self.submitted += 1
        fn()


@pytest.fixture
def tables(tmp_path, monkeypatch):
    monkeypatch.setattr(t, "_REMOVALS", Inline())
    tables = t.PolarisTables.at({
        "type": "sql", "uri": f"sqlite:///{tmp_path}/c.db",
        "warehouse": f"file://{tmp_path}/w",
    })  # fmt: skip
    tables._catalog("token").create_namespace("p")
    for name in ("gone", "kept"):
        tables.create_table("token", "p", name, COLUMNS, ["series_key"])
        data = pa.table({"series_key": ["a", "b"], "value": [1.0, 2.0]},
                        schema=pa.schema([pa.field("series_key", pa.string(), False),
                                          pa.field("value", pa.float64())]))  # fmt: skip
        tables.write("token", "p", name, data, "append")
    return tables


def location(tables, name) -> Path:
    table = tables._catalog("token").load_table(("p", name))
    return Path(table.metadata.location.removeprefix("file://"))


def files(path: Path) -> list[str]:
    return [os.path.join(d, f) for d, _, fs in os.walk(path) for f in fs]


def test_a_dropped_table_is_gone_and_so_are_its_files(tables):
    gone, kept = location(tables, "gone"), location(tables, "kept")
    assert files(gone) and files(kept)

    tables.drop_table("token", "p", "gone")

    assert not tables._catalog("token").table_exists(("p", "gone"))
    assert not files(gone)
    assert files(kept), "another table's files stay"
    assert (
        tables._catalog("token").load_table(("p", "kept")).scan().to_arrow().num_rows
        == 2
    )


def test_dropping_a_missing_table_is_fine(tables):
    tables.drop_table("token", "p", "never")
    assert t._REMOVALS.submitted == 0


def test_files_left_behind_are_logged_not_raised(tables, monkeypatch, caplog):
    """The catalog entry is gone either way; the files are no table's."""

    def failing(fs, path):
        raise OSError("access denied")

    monkeypatch.setattr(t, "_delete_tree", failing)
    tables.drop_table("token", "p", "gone")
    assert not tables._catalog("token").table_exists(("p", "gone"))
    assert "couldn't delete the files of dropped table" in caplog.text


def test_a_shallow_location_is_never_deleted(tables, monkeypatch):
    """A location that could be a bucket's root fails the drop before anything goes."""

    class Table:
        class metadata:
            location = "s3://warehouse/p"

        io = t.PyArrowFileIO({})

    with pytest.raises(t.TableError, match="not a table's location"):
        t.files_remover(Table)


def stubbed():
    import boto3
    from botocore.stub import Stubber

    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="k", aws_secret_access_key="s"
    )
    return client, Stubber(client)


def test_s3_objects_go_in_batches_under_the_prefix():
    """Listed under `<table>/` and deleted with DeleteObjects: the location itself is
    never looked up, and nothing is put (no directory markers)."""
    client, stub = stubbed()
    prefix = "platform/results_x_v1/"
    keys = [f"{prefix}data/{i}.parquet" for i in range(3)] + [
        f"{prefix}metadata/m.json"
    ]
    stub.add_response(
        "list_objects_v2",
        {"Contents": [{"Key": k} for k in keys], "IsTruncated": False},
        {"Bucket": "warehouse", "Prefix": prefix, "MaxKeys": t.DELETE_BATCH},
    )
    stub.add_response(
        "delete_objects",
        {},
        {
            "Bucket": "warehouse",
            "Delete": {"Objects": [{"Key": k} for k in keys], "Quiet": True},
        },
    )
    with stub:
        assert t._delete_s3_prefix(client, "warehouse", prefix) == 4
    stub.assert_no_pending_responses()


def test_s3_objects_not_deleted_raise():
    client, stub = stubbed()
    prefix = "platform/results_x_v1/"
    stub.add_response(
        "list_objects_v2",
        {"Contents": [{"Key": f"{prefix}a"}], "IsTruncated": False},
    )
    stub.add_response(
        "delete_objects",
        {"Errors": [{"Key": f"{prefix}a", "Code": "AccessDenied", "Message": "no"}]},
    )
    with stub, pytest.raises(OSError, match="1 of 1 not deleted.*AccessDenied"):
        t._delete_s3_prefix(client, "warehouse", prefix)
