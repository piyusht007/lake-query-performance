from __future__ import annotations

from pathlib import Path

import pytest

from bench.delta_log_reader import SnapshotCache
from bench.generate_data import START_DATE, generate
from bench.object_store import LocalFileCache, LocalObjectStore
from bench.strategies import STRATEGIES, Context, Query, delta_rs_reference, normalise


@pytest.fixture(scope="module")
def ctx(tmp_path_factory: pytest.TempPathFactory) -> Context:
    root = tmp_path_factory.mktemp("strategies")
    table = root / "kpi_events"
    generate(table, days=3, hours=6, rows_per_file=20, checkpoint_interval=5, quiet=True)
    store = LocalObjectStore(table)
    return Context(store, SnapshotCache(store), LocalFileCache(store, root / "cache"), 4, str(table))


@pytest.mark.parametrize("key", list(STRATEGIES))
def test_strategy_matches_delta_rs(ctx: Context, key: str) -> None:
    query = Query(
        predicates=[
            ("event_date", "in", [START_DATE.isoformat(), "2026-01-03"]),
            ("region", "=", "emea"),
            ("hour", ">=", 1),
            ("hour", "<=", 3),
        ]
    )
    expected, _ = delta_rs_reference(ctx, query)
    _, fn = STRATEGIES[key]
    for _ in range(2):  # second run exercises the warm caches
        result, info = fn(ctx, query)
        assert normalise(result) == normalise(expected)
    assert info.files_scanned <= info.files_active


def test_empty_result(ctx: Context) -> None:
    query = Query(predicates=[("hour", ">", 1000)])
    for _, fn in STRATEGIES.values():
        result, _ = fn(ctx, query)
        assert result.num_rows == 0


def test_injected_latency_is_charged(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("x")
    store = LocalObjectStore(tmp_path, latency_ms=5)
    store.get("a.txt")
    store.list("")
    assert store.stats.snapshot() == {"requests": 2, "list": 1, "get": 1, "head": 0, "bytes": 1}
