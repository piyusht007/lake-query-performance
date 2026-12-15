"""A minimal, dependency-light Delta Lake log-replay reader.

This is intentionally small so it is easy to read alongside the blog post. It
supports what an interactive read path needs:

* discover the newest checkpoint and the JSON commits after it,
* replay ``add`` / ``remove`` actions into the active file set,
* parse per-file statistics (``numRecords``, ``minValues``, ``maxValues``,
  ``nullCount``) and partition values,
* prune files with partition predicates and min/max statistics,
* refresh a cached snapshot incrementally by probing for new commits only.

It does **not** implement deletion vectors, column mapping, V2/sidecar
checkpoints or change data feed. Tables that need those features are rejected
rather than read incorrectly.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq

from bench.object_store import LocalObjectStore

LOG_DIR = "_delta_log"
_COMMIT_RE = re.compile(r"^(\d{20})\.json$")
_CHECKPOINT_RE = re.compile(r"^(\d{20})\.checkpoint(?:\.(\d{10})\.(\d{10}))?\.parquet$")

Predicate = tuple[str, str, Any]
SUPPORTED_OPS = {"=", "==", "!=", "<", "<=", ">", ">=", "in"}


class UnsupportedTableError(RuntimeError):
    """Raised when a table uses a Delta feature this reader does not implement."""


@dataclass
class AddFile:
    path: str
    size: int
    partition_values: dict[str, str | None]
    stats: dict[str, Any] | None = None
    modification_time: int = 0

    @property
    def num_records(self) -> int | None:
        return None if self.stats is None else self.stats.get("numRecords")


@dataclass
class Snapshot:
    version: int
    files: dict[str, AddFile]
    schema: dict[str, str]
    partition_columns: list[str]
    configuration: dict[str, str] = field(default_factory=dict)
    protocol: dict[str, Any] = field(default_factory=dict)
    checkpoint_version: int | None = None
    commits_replayed: int = 0

    @property
    def active_files(self) -> list[AddFile]:
        return sorted(self.files.values(), key=lambda f: f.path)

    def num_records(self) -> int:
        return sum(f.num_records or 0 for f in self.files.values())


# --------------------------------------------------------------------------- parsing


def _as_dict(value: Any) -> dict[str, Any]:
    """Checkpoint maps arrive from Arrow as lists of (key, value) tuples."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return dict(value)
    return {k: v for k, v in value}


def _parse_stats(add: dict[str, Any]) -> dict[str, Any] | None:
    parsed = add.get("stats_parsed")
    if parsed:
        return parsed
    raw = add.get("stats")
    if not raw:
        return None
    return json.loads(raw)


def _parse_schema(schema_string: str) -> dict[str, str]:
    schema = json.loads(schema_string)
    out: dict[str, str] = {}
    for f in schema.get("fields", []):
        t = f["type"]
        out[f["name"]] = t if isinstance(t, str) else t.get("type", "struct")
    return out


class _ReplayState:
    def __init__(self) -> None:
        self.files: dict[str, AddFile] = {}
        self.metadata: dict[str, Any] | None = None
        self.protocol: dict[str, Any] = {}

    def apply(self, action: dict[str, Any]) -> None:
        if (add := action.get("add")) is not None:
            if add.get("deletionVector"):
                raise UnsupportedTableError("deletion vectors are not supported by this reader")
            path = unquote(add["path"])
            self.files[path] = AddFile(
                path=path,
                size=int(add.get("size") or 0),
                partition_values=_as_dict(add.get("partitionValues")),
                stats=_parse_stats(add),
                modification_time=int(add.get("modificationTime") or 0),
            )
        elif (remove := action.get("remove")) is not None:
            self.files.pop(unquote(remove["path"]), None)
        elif (meta := action.get("metaData")) is not None:
            self.metadata = meta
        elif (proto := action.get("protocol")) is not None:
            self.protocol = proto
            features = set(proto.get("readerFeatures") or [])
            unsupported = features - {"timestampNtz"}
            if unsupported:
                raise UnsupportedTableError(f"unsupported reader features: {sorted(unsupported)}")

    def to_snapshot(self, version: int, checkpoint_version: int | None, commits: int) -> Snapshot:
        if self.metadata is None:
            raise ValueError("no metaData action found while replaying the Delta log")
        meta = self.metadata
        config = _as_dict(meta.get("configuration"))
        if config.get("delta.columnMapping.mode", "none") != "none":
            raise UnsupportedTableError("column mapping is not supported by this reader")
        return Snapshot(
            version=version,
            files=self.files,
            schema=_parse_schema(meta["schemaString"]),
            partition_columns=list(meta.get("partitionColumns") or []),
            configuration=config,
            protocol=self.protocol,
            checkpoint_version=checkpoint_version,
            commits_replayed=commits,
        )


def _commit_key(version: int) -> str:
    return f"{LOG_DIR}/{version:020d}.json"


def _read_commit(store: LocalObjectStore, version: int) -> list[dict[str, Any]]:
    text = store.get(_commit_key(version)).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _read_checkpoint(store: LocalObjectStore, keys: Sequence[str]) -> Iterable[dict[str, Any]]:
    for key in keys:
        table = pq.read_table(pa.BufferReader(store.get(key)))
        for column in ("protocol", "metaData", "add"):
            if column not in table.column_names:
                continue
            for value in table.column(column).to_pylist():
                if value is not None:
                    yield {column: value}
        # `remove` tombstones in a checkpoint are kept only for VACUUM; the add set
        # in a checkpoint is already reconciled, so they are skipped on purpose.


def _discover(names: Iterable[str]) -> tuple[list[int], dict[int, list[str]]]:
    commits: list[int] = []
    checkpoints: dict[int, list[str]] = {}
    for name in names:
        if m := _COMMIT_RE.match(name):
            commits.append(int(m.group(1)))
        elif m := _CHECKPOINT_RE.match(name):
            checkpoints.setdefault(int(m.group(1)), []).append(name)
    return sorted(commits), checkpoints


def _complete_checkpoints(checkpoints: dict[int, list[str]]) -> dict[int, list[str]]:
    complete: dict[int, list[str]] = {}
    for version, names in checkpoints.items():
        single = [n for n in names if n.count(".") == 2]
        if single:
            complete[version] = single[:1]
            continue
        parts = sorted(names)
        total = int(_CHECKPOINT_RE.match(parts[0]).group(3))  # type: ignore[union-attr]
        if len(parts) == total:
            complete[version] = parts
    return complete


def replay(
    store: LocalObjectStore,
    version: int | None = None,
    *,
    use_checkpoint: bool = True,
    io_threads: int = 8,
) -> Snapshot:
    """Build a snapshot by listing ``_delta_log`` and replaying actions.

    Commits after the checkpoint are fetched concurrently (as real engines do) and
    then applied strictly in version order.
    """
    commits, checkpoints = _discover(store.list(LOG_DIR))
    if not commits and not checkpoints:
        raise FileNotFoundError(f"no Delta log found under {store.root / LOG_DIR}")
    latest = max(commits + list(checkpoints))
    target = latest if version is None else version
    if target > latest:
        raise ValueError(f"version {target} does not exist (latest is {latest})")

    state = _ReplayState()
    start = 0
    cp_version: int | None = None
    if use_checkpoint:
        candidates = [v for v in _complete_checkpoints(checkpoints) if v <= target]
        if candidates:
            cp_version = max(candidates)
            keys = [f"{LOG_DIR}/{n}" for n in _complete_checkpoints(checkpoints)[cp_version]]
            for action in _read_checkpoint(store, keys):
                state.apply(action)
            start = cp_version + 1

    needed = [v for v in commits if start <= v <= target]
    expected = list(range(start, target + 1))
    if needed != expected:
        missing = sorted(set(expected) - set(needed))
        raise ValueError(f"Delta log is missing commits {missing[:5]}... (was it cleaned up?)")

    with ThreadPoolExecutor(max_workers=max(1, io_threads)) as pool:
        for actions in pool.map(lambda v: _read_commit(store, v), needed):
            for action in actions:
                state.apply(action)
    return state.to_snapshot(target, cp_version, len(needed))


class SnapshotCache:
    """Keeps the latest snapshot in memory and refreshes it incrementally.

    A refresh costs a single HEAD/GET probe for ``version + 1`` when the table has
    not changed, instead of a LIST plus checkpoint read plus N commit reads.
    """

    def __init__(self, store: LocalObjectStore, io_threads: int = 8) -> None:
        self.store = store
        self.io_threads = io_threads
        self._snapshot: Snapshot | None = None
        self.full_replays = 0
        self.incremental_commits = 0

    def get(self) -> Snapshot:
        if self._snapshot is None:
            self._snapshot = replay(self.store, io_threads=self.io_threads)
            self.full_replays += 1
            return self._snapshot
        snap = self._snapshot
        next_version = snap.version + 1
        while self.store.exists(_commit_key(next_version)):
            state = _ReplayState()
            state.files = dict(snap.files)
            state.protocol = snap.protocol
            state.metadata = {
                "schemaString": json.dumps({"fields": [{"name": k, "type": v} for k, v in snap.schema.items()]}),
                "partitionColumns": snap.partition_columns,
                "configuration": snap.configuration,
            }
            for action in _read_commit(self.store, next_version):
                state.apply(action)
            snap = state.to_snapshot(next_version, snap.checkpoint_version, snap.commits_replayed + 1)
            self.incremental_commits += 1
            next_version += 1
        self._snapshot = snap
        return snap

    def invalidate(self) -> None:
        self._snapshot = None


# --------------------------------------------------------------------------- pruning


def _coerce(value: Any, delta_type: str) -> Any:
    """Coerce partition-value strings / JSON stats into comparable Python values."""
    if value is None:
        return None
    if delta_type in {"byte", "short", "integer", "long"}:
        return int(value)
    if delta_type in {"float", "double"} or delta_type.startswith("decimal"):
        return float(value)
    if delta_type == "boolean":
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if delta_type == "date":
        return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value)[:10])
    if delta_type in {"timestamp", "timestamp_ntz"}:
        if isinstance(value, dt.datetime):
            return value
        text = str(value).replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(text)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)
    return str(value)


def _values_match(lo: Any, hi: Any, op: str, target: Any) -> bool:
    """Can a file whose column values lie in [lo, hi] contain a matching row?"""
    if op in {"=", "=="}:
        return lo <= target <= hi
    if op == "!=":
        return not (lo == hi == target)
    if op == "<":
        return lo < target
    if op == "<=":
        return lo <= target
    if op == ">":
        return hi > target
    if op == ">=":
        return hi >= target
    if op == "in":
        return any(lo <= t <= hi for t in target)
    raise ValueError(f"unsupported operator {op!r}")


def file_may_match(file: AddFile, predicates: Sequence[Predicate], snapshot: Snapshot) -> bool:
    """Conservative check: returns False only when the file provably has no match."""
    for column, op, raw_target in predicates:
        if op not in SUPPORTED_OPS:
            raise ValueError(f"unsupported operator {op!r}")
        delta_type = snapshot.schema.get(column, "string")
        if op == "in":
            target: Any = [_coerce(v, delta_type) for v in raw_target]
        else:
            target = _coerce(raw_target, delta_type)

        if column in snapshot.partition_columns:
            value = _coerce(file.partition_values.get(column), delta_type)
            if value is None or not _values_match(value, value, op, target):
                return False
            continue

        stats = file.stats
        if not stats:
            continue
        lo = stats.get("minValues", {}).get(column)
        hi = stats.get("maxValues", {}).get(column)
        if lo is None or hi is None:
            nulls = stats.get("nullCount", {}).get(column)
            if nulls is not None and nulls == stats.get("numRecords"):
                return False  # all-null column can never satisfy a comparison
            continue
        try:
            if not _values_match(_coerce(lo, delta_type), _coerce(hi, delta_type), op, target):
                return False
        except (TypeError, ValueError):
            continue  # stats we cannot interpret are never used to skip a file
    return True


def prune_files(
    snapshot: Snapshot,
    predicates: Sequence[Predicate],
    *,
    use_stats: bool = True,
) -> list[AddFile]:
    """Return active files that may contain rows matching all ``predicates``."""
    if not use_stats:
        predicates = [p for p in predicates if p[0] in snapshot.partition_columns]
    return [f for f in snapshot.active_files if file_may_match(f, predicates, snapshot)]


# ------------------------------------------------------------------- row filtering


def arrow_filter(predicates: Sequence[Predicate]) -> Any:
    """Translate predicates into a ``pyarrow.compute`` expression (or ``None``)."""
    import pyarrow.compute as pc

    expr = None
    for column, op, value in predicates:
        field_ = pc.field(column)
        if op in {"=", "=="}:
            term = field_ == value
        elif op == "!=":
            term = field_ != value
        elif op == "<":
            term = field_ < value
        elif op == "<=":
            term = field_ <= value
        elif op == ">":
            term = field_ > value
        elif op == ">=":
            term = field_ >= value
        elif op == "in":
            term = field_.isin(list(value))
        else:
            raise ValueError(f"unsupported operator {op!r}")
        expr = term if expr is None else expr & term
    return expr


ARROW_TYPES = {
    "string": pa.string(),
    "integer": pa.int32(),
    "long": pa.int64(),
    "short": pa.int16(),
    "byte": pa.int8(),
    "double": pa.float64(),
    "float": pa.float32(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
}


def read_file(
    data: bytes,
    file: AddFile,
    snapshot: Snapshot,
    columns: Sequence[str] | None = None,
) -> pa.Table:
    """Decode one data file and re-attach its partition columns as constants."""
    wanted = list(columns) if columns is not None else list(snapshot.schema)
    data_cols = [c for c in wanted if c not in snapshot.partition_columns]
    table = pq.read_table(pa.BufferReader(data), columns=data_cols)
    # Newer delta-rs writers may store strings as string_view; normalise so every file shares one schema.
    plain = pa.schema(
        [
            f.with_type(pa.string() if pa.types.is_string_view(f.type) else f.type)
            if not pa.types.is_binary_view(f.type)
            else f.with_type(pa.binary())
            for f in table.schema
        ]
    )
    if plain != table.schema:
        table = table.cast(plain)
    for col in wanted:
        if col in snapshot.partition_columns:
            arrow_type = ARROW_TYPES.get(snapshot.schema.get(col, "string"), pa.string())
            value = _coerce(file.partition_values.get(col), snapshot.schema.get(col, "string"))
            table = table.append_column(pa.field(col, arrow_type), pa.array([value] * table.num_rows, type=arrow_type))
    return table.select(wanted)
