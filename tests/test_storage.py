import json
import os
from pathlib import Path

import polars as pl
import pytest

from lakekit.storage import (
    is_done,
    marker_path,
    partition_path,
    read_marker,
    read_raw_json,
    write_parquet,
    write_raw_json,
)


def test_partition_path_layout(tmp_path):
    p = partition_path(tmp_path, "clean", "src/table", "part-0.parquet", season=2026, week=3)
    assert p == tmp_path / "clean" / "src" / "table" / "season=2026" / "week=3" / "part-0.parquet"
    d = partition_path(tmp_path, "raw", "things", season=2026)
    assert d == tmp_path / "raw" / "things" / "season=2026"


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        (("bronze", "x"), {}),  # unknown layer
        (("raw", "../escape"), {}),
        (("raw", "x"), {"week": "../1"}),
        (("raw", "x", "a/b.json"), {}),
        (("raw", "x"), {"week": None}),
    ],
)
def test_partition_path_rejects_bad_input(tmp_path, args, kwargs):
    with pytest.raises(ValueError):
        partition_path(tmp_path, *args, **kwargs)


def test_write_parquet_atomic_with_marker_and_sort(tmp_path):
    path = partition_path(tmp_path, "clean", "t", "part-0.parquet", season=2026, week=1)
    df = pl.DataFrame({"key": ["b", "a", "a"], "t_ns": [1, 2, 1], "v": [10, 20, 30]})
    assert not is_done(path)
    assert write_parquet(df, path, sort_by=["key", "t_ns"], ingested_at_ns=123) == "written"
    assert is_done(path)

    back = pl.read_parquet(path)
    assert back["key"].to_list() == ["a", "a", "b"]
    assert back["t_ns"].to_list() == [1, 2, 1]
    assert read_marker(path) == {"row_count": 3, "ingested_at_ns": 123}
    assert marker_path(path).name.startswith("_SUCCESS")
    # No temp files left behind; only the data file and its marker.
    assert sorted(p.name for p in path.parent.iterdir()) == sorted(
        [path.name, marker_path(path).name]
    )


def test_second_write_is_skipped_and_mtime_unchanged(tmp_path):
    path = partition_path(tmp_path, "clean", "t", "part-0.parquet", season=2026, week=2)
    df = pl.DataFrame({"a": [1, 2]})
    assert write_parquet(df, path) == "written"
    mtime = os.stat(path).st_mtime_ns
    marker_mtime = os.stat(marker_path(path)).st_mtime_ns

    assert write_parquet(pl.DataFrame({"a": [9, 9, 9]}), path) == "skipped"
    assert os.stat(path).st_mtime_ns == mtime
    assert os.stat(marker_path(path)).st_mtime_ns == marker_mtime
    assert pl.read_parquet(path)["a"].to_list() == [1, 2]

    assert write_parquet(pl.DataFrame({"a": [9, 9, 9]}), path, overwrite=True) == "written"
    assert pl.read_parquet(path)["a"].to_list() == [9, 9, 9]
    assert read_marker(path)["row_count"] == 3


def test_write_raw_json_roundtrip_and_skip(tmp_path):
    path = partition_path(tmp_path, "raw", "src/items", "page-0001.json", season=2026)
    records = [{"id": "x", "price": "0.5600"}, {"id": "y", "price": "0.4400"}]
    assert write_raw_json(records, path, ingested_at_ns=7) == "written"
    assert read_raw_json(path) == records
    assert read_marker(path) == {"row_count": 2, "ingested_at_ns": 7}
    mtime = os.stat(path).st_mtime_ns
    assert write_raw_json([{"id": "z"}], path) == "skipped"
    assert os.stat(path).st_mtime_ns == mtime
    assert read_raw_json(path) == records


def test_marker_without_data_is_not_done(tmp_path):
    path = Path(tmp_path) / "raw" / "x" / "a.json"
    path.parent.mkdir(parents=True)
    marker_path(path).write_text(json.dumps({"row_count": 1, "ingested_at_ns": 1}))
    assert not is_done(path)
    assert write_raw_json({"single": "object"}, path) == "written"
    assert read_marker(path)["row_count"] == 1


def test_data_without_marker_is_not_done_and_gets_rewritten(tmp_path):
    path = partition_path(tmp_path, "raw", "x", "a.json")
    path.parent.mkdir(parents=True)
    path.write_text("partial garbage")  # e.g. a crashed non-atomic writer
    assert not is_done(path)
    assert write_raw_json([1, 2, 3], path) == "written"
    assert read_raw_json(path) == [1, 2, 3]


def test_failed_write_leaves_no_temp_file_and_no_marker(tmp_path):
    path = partition_path(tmp_path, "raw", "x", "a.json")
    with pytest.raises(TypeError):
        write_raw_json([object()], path)  # not JSON-serialisable
    assert not is_done(path)
    assert not path.parent.exists() or list(path.parent.iterdir()) == []
