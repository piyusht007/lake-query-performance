from __future__ import annotations

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from bench.delta_log_reader import (
    AddFile,
    Snapshot,
    SnapshotCache,
    UnsupportedTableError,
    arrow_filter,
    file_may_match,
    prune_files,
    read_file,
    replay,
)
from bench.generate_data import generate
from bench.object_store import LocalObjectStore


def _batch(day: str, region: str, hours: list[int], kpi: str = "latency") -> pa.Table:
    n = len(hours)
    return pa.table(
        {
            "event_date": pa.array([day] * n, pa.string()),
            "region": pa.array([region] * n, pa.string()),
            "hour": pa.array(hours, pa.int32()),
            "kpi": pa.array([kpi] * n, pa.string()),
            "latency_ms": pa.array([float(h) * 1.5 for h in hours], pa.float64()),
        }
    )


def _write(path: Path, table: pa.Table, **config: str) -> None:
    write_deltalake(
        str(path),
        table,
        mode="append",
        partition_by=["event_date", "region"],
        configuration=config or None,
    )


def _delta_rs_paths(path: Path) -> set[str]:
    return set(pa.table(DeltaTable(str(path)).get_add_actions(flatten=True)).column("path").to_pylist())


def _read_pruned(path: Path, predicates) -> pa.Table:
    store = LocalObjectStore(path)
    snap = replay(store)
    files = prune_files(snap, predicates)
    cols = ["event_date", "region", "hour", "kpi", "latency_ms"]
    tables = [read_file(store.get(f.path), f, snap, cols) for f in files]
    table = pa.concat_tables(tables) if tables else pa.table({c: [] for c in cols})
    expr = arrow_filter(predicates)
    return table.filter(expr) if expr is not None and table.num_rows else table


def _sorted_rows(table: pa.Table) -> list[tuple]:
    cols = ["event_date", "region", "hour", "kpi", "latency_ms"]
    return sorted(tuple(r[c] for c in cols) for r in table.select(cols).to_pylist())


# ---------------------------------------------------------------- log replay


@pytest.fixture()
def small_table(tmp_path: Path) -> Path:
    path = tmp_path / "t"
    for i, region in enumerate(["emea", "amer", "emea", "apac"]):
        _write(path, _batch(f"2026-01-0{i % 2 + 1}", region, [i, i + 1, i + 2]))
    return path


def test_replay_matches_delta_rs_active_files(small_table: Path) -> None:
    snap = replay(LocalObjectStore(small_table))
    assert snap.version == DeltaTable(str(small_table)).version()
    assert set(snap.files) == _delta_rs_paths(small_table)
    assert snap.partition_columns == ["event_date", "region"]
    assert snap.schema["hour"] == "integer"
    assert snap.num_records() == 12


def test_remove_actions_drop_files(small_table: Path) -> None:
    before = set(replay(LocalObjectStore(small_table)).files)
    DeltaTable(str(small_table)).delete("region = 'emea'")
    snap = replay(LocalObjectStore(small_table))
    assert set(snap.files) == _delta_rs_paths(small_table)
    assert not any(f.partition_values["region"] == "emea" for f in snap.files.values())
    assert set(snap.files) < before


def test_overwrite_removes_everything_then_adds(small_table: Path) -> None:
    write_deltalake(str(small_table), _batch("2026-02-01", "latam", [5]), mode="overwrite")
    snap = replay(LocalObjectStore(small_table))
    assert set(snap.files) == _delta_rs_paths(small_table)
    assert len(snap.files) == 1
    assert next(iter(snap.files.values())).partition_values == {"event_date": "2026-02-01", "region": "latam"}


def test_time_travel_to_older_version(small_table: Path) -> None:
    snap_v1 = replay(LocalObjectStore(small_table), version=1)
    expected = set(
        pa.table(DeltaTable(str(small_table), version=1).get_add_actions(flatten=True)).column("path").to_pylist()
    )
    assert snap_v1.version == 1
    assert set(snap_v1.files) == expected


def test_missing_version_raises(small_table: Path) -> None:
    with pytest.raises(ValueError):
        replay(LocalObjectStore(small_table), version=99)


# ---------------------------------------------------------------- checkpoints


def test_checkpoint_is_used_and_matches_full_replay(tmp_path: Path) -> None:
    path = tmp_path / "cp"
    for i in range(7):
        _write(
            path,
            _batch("2026-01-01", ["emea", "amer"][i % 2], [i]),
            **({"delta.checkpointInterval": "3"} if i == 0 else {}),
        )
    DeltaTable(str(path)).delete("hour = 1")
    _write(path, _batch("2026-01-02", "emea", [9]))

    store = LocalObjectStore(path)
    with_cp = replay(store)
    without_cp = replay(LocalObjectStore(path), use_checkpoint=False)

    assert with_cp.checkpoint_version is not None
    assert with_cp.commits_replayed < without_cp.commits_replayed
    assert set(with_cp.files) == set(without_cp.files) == _delta_rs_paths(path)
    assert {f.path: f.stats for f in with_cp.active_files} == {f.path: f.stats for f in without_cp.active_files}


def test_checkpoint_survives_log_cleanup(tmp_path: Path) -> None:
    """After old JSON commits are expired, only checkpoint + tail must be needed."""
    path = tmp_path / "cleanup"
    for i in range(5):
        _write(path, _batch("2026-01-01", "emea", [i]))
    dt_ = DeltaTable(str(path))
    dt_.create_checkpoint()
    cp_version = dt_.version()
    for i in range(2):
        _write(path, _batch("2026-01-03", "amer", [i]))
    for v in range(cp_version + 1):
        (path / "_delta_log" / f"{v:020d}.json").unlink()

    snap = replay(LocalObjectStore(path))
    assert snap.checkpoint_version == cp_version
    assert snap.commits_replayed == 2
    assert len(snap.files) == 7
    with pytest.raises(ValueError):
        replay(LocalObjectStore(path), use_checkpoint=False)


def test_checkpoint_reads_fewer_objects(tmp_path: Path) -> None:
    path = tmp_path / "io"
    for i in range(12):
        _write(path, _batch("2026-01-01", "emea", [i]))
    DeltaTable(str(path)).create_checkpoint()
    store = LocalObjectStore(path)
    replay(store)
    with_cp = store.stats.requests
    store.stats.reset()
    replay(store, use_checkpoint=False)
    assert with_cp < store.stats.requests


# ---------------------------------------------------------------- snapshot cache


def test_snapshot_cache_refreshes_incrementally(small_table: Path) -> None:
    store = LocalObjectStore(small_table)
    cache = SnapshotCache(store)
    first = cache.get()
    store.stats.reset()
    assert cache.get().version == first.version
    assert store.stats.snapshot()["requests"] == 1  # one probe for version + 1

    _write(small_table, _batch("2026-01-05", "amer", [3]))
    DeltaTable(str(small_table)).delete("region = 'apac'")
    refreshed = cache.get()
    fresh = replay(LocalObjectStore(small_table))
    assert cache.full_replays == 1
    assert cache.incremental_commits == 2
    assert refreshed.version == fresh.version
    assert set(refreshed.files) == set(fresh.files) == _delta_rs_paths(small_table)


# ---------------------------------------------------------------- pruning


def _snapshot(partition_columns=("event_date",), schema=None) -> Snapshot:
    return Snapshot(
        version=0,
        files={},
        schema=schema or {"event_date": "string", "hour": "integer", "kpi": "string", "ts": "timestamp"},
        partition_columns=list(partition_columns),
    )


def _file(stats, day="2026-01-01") -> AddFile:
    return AddFile(path="f.parquet", size=1, partition_values={"event_date": day}, stats=stats)


STATS = {
    "numRecords": 10,
    "minValues": {"hour": 5, "kpi": "b"},
    "maxValues": {"hour": 8, "kpi": "d"},
    "nullCount": {"hour": 0, "kpi": 0},
}


@pytest.mark.parametrize(
    ("predicate", "expected"),
    [
        (("hour", "=", 6), True),
        (("hour", "=", 9), False),
        (("hour", "<", 5), False),
        (("hour", "<=", 5), True),
        (("hour", ">", 8), False),
        (("hour", ">=", 8), True),
        (("hour", "in", [1, 2, 9]), False),
        (("hour", "in", [1, 7]), True),
        (("hour", "!=", 6), True),
        (("kpi", "=", "a"), False),
        (("kpi", "=", "c"), True),
        (("event_date", "=", "2026-01-01"), True),
        (("event_date", "in", ["2026-01-02"]), False),
        (("event_date", ">=", "2026-01-02"), False),
    ],
)
def test_file_may_match(predicate, expected) -> None:
    assert file_may_match(_file(STATS), [predicate], _snapshot()) is expected


def test_missing_stats_never_prune() -> None:
    snap = _snapshot()
    assert file_may_match(_file(None), [("hour", "=", 99)], snap)
    assert file_may_match(_file({"numRecords": 3, "minValues": {}, "maxValues": {}}), [("hour", "=", 99)], snap)
    # partition predicates still apply without stats
    assert not file_may_match(_file(None), [("event_date", "=", "2030-01-01")], snap)


def test_all_null_column_is_pruned() -> None:
    stats = {"numRecords": 4, "minValues": {}, "maxValues": {}, "nullCount": {"hour": 4}}
    assert not file_may_match(_file(stats), [("hour", ">", 1)], _snapshot())


def test_timestamp_stats_are_compared_as_datetimes() -> None:
    stats = {
        "numRecords": 2,
        "minValues": {"ts": "2026-01-01T10:00:00.000Z"},
        "maxValues": {"ts": "2026-01-01T11:00:00.000Z"},
    }
    utc = dt.timezone.utc
    assert file_may_match(_file(stats), [("ts", ">=", dt.datetime(2026, 1, 1, 10, 30, tzinfo=utc))], _snapshot())
    assert not file_may_match(_file(stats), [("ts", ">", dt.datetime(2026, 1, 1, 12, tzinfo=utc))], _snapshot())


def test_deletion_vectors_are_rejected() -> None:
    from bench.delta_log_reader import _ReplayState

    state = _ReplayState()
    with pytest.raises(UnsupportedTableError):
        state.apply({"add": {"path": "x", "size": 1, "partitionValues": {}, "deletionVector": {"storageType": "u"}}})


@pytest.fixture(scope="module")
def generated_table(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("gen") / "kpi_events"
    generate(path, days=3, hours=6, rows_per_file=20, checkpoint_interval=5, quiet=True)
    return path


@pytest.mark.parametrize(
    "predicates",
    [
        [("event_date", "=", "2026-01-02"), ("region", "=", "emea"), ("hour", ">=", 2), ("hour", "<=", 3)],
        [("event_date", "in", ["2026-01-01", "2026-01-03"]), ("hour", "=", 5)],
        [("region", "in", ["apac", "latam"]), ("hour", "<", 2)],
        [("hour", ">", 4)],
        [("event_date", "=", "2026-01-02"), ("region", "=", "latam")],  # deleted partition
        [("hour", ">", 100)],
    ],
)
def test_pruned_read_matches_delta_rs(generated_table: Path, predicates) -> None:
    cols = ["event_date", "region", "hour", "kpi", "latency_ms"]
    expected = pa.table(DeltaTable(str(generated_table)).to_pyarrow_table(columns=cols, filters=predicates))
    actual = _read_pruned(generated_table, predicates)
    assert _sorted_rows(actual) == _sorted_rows(expected)


def test_pruning_skips_files_on_generated_table(generated_table: Path) -> None:
    snap = replay(LocalObjectStore(generated_table))
    assert set(snap.files) == _delta_rs_paths(generated_table)
    assert snap.checkpoint_version is not None
    preds = [("event_date", "=", "2026-01-03"), ("region", "=", "emea"), ("hour", "=", 4)]
    partition_only = prune_files(snap, preds, use_stats=False)
    with_stats = prune_files(snap, preds)
    assert len(with_stats) < len(partition_only) < len(snap.files)
    assert all(f.stats["minValues"]["hour"] <= 4 <= f.stats["maxValues"]["hour"] for f in with_stats)
