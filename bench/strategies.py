"""The five read strategies compared by the benchmark, plus a delta-rs reference.

Every strategy answers the same interactive KPI question::

    SELECT region, kpi, count(*), avg(latency_ms), max(latency_ms), avg(success)
    FROM kpi_events
    WHERE event_date IN (...) AND region = ... AND hour BETWEEN ... AND ...
    GROUP BY region, kpi

Strategies are cumulative, each adding one technique on top of the previous one.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

from bench.delta_log_reader import (
    ARROW_TYPES,
    AddFile,
    Predicate,
    Snapshot,
    SnapshotCache,
    arrow_filter,
    prune_files,
    read_file,
    replay,
)
from bench.object_store import LocalFileCache, LocalObjectStore

QUERY_COLUMNS = ["region", "kpi", "hour", "latency_ms", "success"]


@dataclass
class Query:
    predicates: list[Predicate]
    group_by: list[str] = field(default_factory=lambda: ["region", "kpi"])
    columns: list[str] = field(default_factory=lambda: list(QUERY_COLUMNS))

    @property
    def needed_columns(self) -> list[str]:
        """Projection: output columns plus any column referenced by a predicate."""
        return list(dict.fromkeys(self.columns + [c for c, _, _ in self.predicates]))


@dataclass
class Context:
    store: LocalObjectStore
    snapshot_cache: SnapshotCache
    file_cache: LocalFileCache
    io_threads: int = 8
    table_uri: str = ""
    duckdb_lock: threading.Lock = field(default_factory=threading.Lock)
    _duckdb: duckdb.DuckDBPyConnection | None = None

    def duckdb(self) -> duckdb.DuckDBPyConnection:
        """A long-lived DuckDB connection, as a query service would keep one."""
        if self._duckdb is None:
            self._duckdb = duckdb.connect()
        return self._duckdb


@dataclass
class RunInfo:
    files_active: int
    files_scanned: int
    rows_scanned: int


def aggregate(table: pa.Table, query: Query) -> pa.Table:
    table = table.append_column("success_i", pc.cast(table.column("success"), pa.int8()))
    out = table.group_by(query.group_by).aggregate(
        [
            ("latency_ms", "count"),
            ("latency_ms", "mean"),
            ("latency_ms", "max"),
            ("success_i", "mean"),
        ]
    )
    return out.rename_columns(query.group_by + ["n", "avg_latency_ms", "max_latency_ms", "success_rate"])


def normalise(result: pa.Table) -> list[tuple[Any, ...]]:
    """Order-insensitive, float-tolerant representation used to compare strategies."""
    rows = []
    for row in result.to_pylist():
        rows.append(tuple(round(v, 6) if isinstance(v, float) else v for v in row.values()))
    return sorted(rows)


def _scan(
    ctx: Context,
    snapshot: Snapshot,
    files: Sequence[AddFile],
    columns: Sequence[str] | None,
) -> pa.Table:
    def load(f: AddFile) -> pa.Table:
        return read_file(ctx.store.get(f.path), f, snapshot, columns)

    with ThreadPoolExecutor(max_workers=ctx.io_threads) as pool:
        tables = list(pool.map(load, files))
    if not tables:
        names = list(columns) if columns else list(snapshot.schema)
        return pa.table(
            {n: pa.array([], ARROW_TYPES.get(snapshot.schema.get(n, "string"), pa.string())) for n in names}
        )
    return pa.concat_tables(tables)


def _rows(files: Sequence[AddFile]) -> int:
    return sum(f.num_records or 0 for f in files)


def _filter_and_aggregate(table: pa.Table, query: Query) -> pa.Table:
    expr = arrow_filter(query.predicates)
    if expr is not None:
        table = table.filter(expr)
    return aggregate(table.select(query.columns), query)


def full_scan(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """(a) Replay the log from scratch, read every active file and every column."""
    snap = replay(ctx.store, io_threads=ctx.io_threads)
    files = snap.active_files
    table = _scan(ctx, snap, files, None)
    return _filter_and_aggregate(table, query), RunInfo(len(files), len(files), _rows(files))


def partition_pruning(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """(b) As (a), but skip files whose partition values cannot match."""
    snap = replay(ctx.store, io_threads=ctx.io_threads)
    files = prune_files(snap, query.predicates, use_stats=False)
    table = _scan(ctx, snap, files, None)
    return _filter_and_aggregate(table, query), RunInfo(len(snap.files), len(files), _rows(files))


def stats_pruning(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """(c) Partition + min/max stats file pruning, and read only needed columns."""
    snap = replay(ctx.store, io_threads=ctx.io_threads)
    files = prune_files(snap, query.predicates)
    table = _scan(ctx, snap, files, query.needed_columns)
    return _filter_and_aggregate(table, query), RunInfo(len(snap.files), len(files), _rows(files))


def cached_snapshot(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """(d) As (c), but reuse an in-memory snapshot refreshed incrementally."""
    snap = ctx.snapshot_cache.get()
    files = prune_files(snap, query.predicates)
    table = _scan(ctx, snap, files, query.needed_columns)
    return _filter_and_aggregate(table, query), RunInfo(len(snap.files), len(files), _rows(files))


def _sql_literal(value: Any) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    return repr(value)


def sql_where(predicates: Sequence[Predicate], skip: set[str]) -> str:
    terms = []
    for column, op, value in predicates:
        if column in skip:
            continue
        if op == "in":
            terms.append(f'"{column}" IN ({", ".join(_sql_literal(v) for v in value)})')
        else:
            sql_op = "=" if op == "==" else op
            terms.append(f'"{column}" {sql_op} {_sql_literal(value)}')
    return " AND ".join(terms) if terms else "TRUE"


def duckdb_pruned(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """(e) Cached snapshot + pruning, local file cache, and DuckDB as the engine.

    Partition predicates are fully answered by pruning; partition values are joined
    back from the snapshot (they are not stored inside Delta data files).
    """
    snap = ctx.snapshot_cache.get()
    files = prune_files(snap, query.predicates)
    with ThreadPoolExecutor(max_workers=ctx.io_threads) as pool:
        local_paths = [p.as_posix() for p in pool.map(lambda f: ctx.file_cache.fetch(f.path), files)]

    part_cols = [c for c in snap.partition_columns if c in query.columns]
    data_cols = [c for c in query.needed_columns if c not in snap.partition_columns]
    parts = pa.table({"local_path": local_paths} | {c: [f.partition_values.get(c) for f in files] for c in part_cols})
    group = ", ".join(f'"{c}"' for c in query.group_by)
    where = sql_where(query.predicates, set(snap.partition_columns))
    if not local_paths:
        return _filter_and_aggregate(_scan(ctx, snap, [], query.needed_columns), query), RunInfo(len(snap.files), 0, 0)
    con = ctx.duckdb()
    with ctx.duckdb_lock:
        con.register("parts", parts)
        cols = ", ".join(f'f."{c}"' for c in data_cols)
        pcols = ", ".join(f'p."{c}"' for c in part_cols)
        file_list = "[" + ", ".join(_sql_literal(p) for p in local_paths) + "]"
        sql = f"""
            WITH scan AS (
                SELECT {cols}{", " if pcols else ""}{pcols}
                FROM read_parquet({file_list}, filename = true) AS f
                JOIN parts AS p ON f.filename = p.local_path
            )
            SELECT {group},
                   count(latency_ms) AS n,
                   avg(latency_ms) AS avg_latency_ms,
                   max(latency_ms) AS max_latency_ms,
                   avg(CAST(success AS TINYINT)) AS success_rate
            FROM scan
            WHERE {where}
            GROUP BY {group}
        """
        rel = con.sql(sql)
        result = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.arrow()
        if hasattr(result, "read_all"):
            result = result.read_all()
        con.unregister("parts")
    return result, RunInfo(len(snap.files), len(files), _rows(files))


def delta_rs_reference(ctx: Context, query: Query) -> tuple[pa.Table, RunInfo]:
    """Reference: delta-rs (``deltalake``) with partition filters + pushdown.

    Used to validate correctness. It reads the local path directly, so the
    simulated object-storage latency does **not** apply to it.
    """
    from deltalake import DeltaTable

    dt = DeltaTable(ctx.table_uri)
    filters = [(c, "=" if op == "==" else op, v) for c, op, v in query.predicates]
    table = pa.table(dt.to_pyarrow_table(columns=query.columns, filters=filters))
    return aggregate(table, query), RunInfo(len(dt.file_uris()), -1, table.num_rows)


Strategy = Callable[[Context, Query], tuple[pa.Table, RunInfo]]

STRATEGIES: dict[str, tuple[str, Strategy]] = {
    "a": ("(a) naive full scan", full_scan),
    "b": ("(b) + partition pruning", partition_pruning),
    "c": ("(c) + stats pruning & projection", stats_pruning),
    "d": ("(d) + cached snapshot", cached_snapshot),
    "e": ("(e) + file cache & DuckDB", duckdb_pruned),
}
