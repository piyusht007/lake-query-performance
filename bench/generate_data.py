"""Generate a synthetic, deliberately "unhealthy" Delta table.

The shape mimics a telemetry / KPI table that is appended to by a streaming or
micro-batch job: every batch is one commit that writes one small file per
region partition. Over time this yields

* many commits in ``_delta_log`` (with periodic checkpoints),
* many small Parquet files per partition,
* ``remove`` actions from a DELETE and a partial compaction (OPTIMIZE).

Usage::

    python -m bench.generate_data --path data/kpi_events --days 14 --hours 24
"""

from __future__ import annotations

import argparse
import datetime as dt
import shutil
import time
from pathlib import Path

import numpy as np
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

REGIONS = ["amer", "emea", "apac", "latam"]
KPIS = ["availability", "latency", "error_rate", "throughput", "saturation"]
START_DATE = dt.date(2026, 1, 1)


def make_batch(rng: np.random.Generator, day: dt.date, hour: int, rows_per_file: int) -> pa.Table:
    n = rows_per_file * len(REGIONS)
    regions = np.repeat(REGIONS, rows_per_file)
    kpi = rng.choice(KPIS, size=n)
    base_latency = {"amer": 40.0, "emea": 55.0, "apac": 80.0, "latam": 95.0}
    latency = np.array([base_latency[r] for r in regions]) + rng.gamma(2.0, 10.0, size=n)
    payload = [f"trace={rng.integers(1 << 62):016x};build=2026.{hour:02d};" * 3 for _ in range(n)]
    return pa.table(
        {
            "event_date": pa.array([day.isoformat()] * n, pa.string()),
            "region": pa.array(regions, pa.string()),
            "hour": pa.array(np.full(n, hour), pa.int32()),
            "minute": pa.array(rng.integers(0, 60, size=n), pa.int32()),
            "device_id": pa.array(rng.integers(0, 50_000, size=n), pa.int64()),
            "kpi": pa.array(kpi, pa.string()),
            "latency_ms": pa.array(latency.round(3), pa.float64()),
            "success": pa.array(rng.random(n) > 0.02, pa.bool_()),
            "payload": pa.array(payload, pa.string()),
        }
    )


def generate(
    path: str | Path,
    days: int = 14,
    hours: int = 24,
    rows_per_file: int = 200,
    checkpoint_interval: int = 50,
    seed: int = 7,
    maintenance: bool = True,
    quiet: bool = False,
) -> dict[str, int]:
    path = Path(path)
    shutil.rmtree(path, ignore_errors=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    t0 = time.perf_counter()
    first = True
    for d in range(days):
        day = START_DATE + dt.timedelta(days=d)
        for hour in range(hours):
            write_deltalake(
                str(path),
                make_batch(rng, day, hour, rows_per_file),
                mode="append",
                partition_by=["event_date", "region"],
                configuration={"delta.checkpointInterval": str(checkpoint_interval)} if first else None,
            )
            first = False
        if not quiet:
            print(f"  wrote {day} ({hours} commits)", flush=True)

    if maintenance:
        table = DeltaTable(str(path))
        # A GDPR-style delete of one region-day rewrites/removes files (remove actions).
        victim = (START_DATE + dt.timedelta(days=min(1, days - 1))).isoformat()
        table.delete(f"event_date = '{victim}' AND region = 'latam'")
        # Compact only the oldest day, the way a nightly OPTIMIZE job with a
        # partition filter would; newer partitions keep their small files.
        table = DeltaTable(str(path))
        table.optimize.compact(partition_filters=[("event_date", "=", START_DATE.isoformat())])

    table = DeltaTable(str(path))
    actions = pa.table(table.get_add_actions(flatten=True))
    log_files = list((path / "_delta_log").iterdir())
    summary = {
        "version": table.version(),
        "active_files": actions.num_rows,
        "rows": int(pa.compute.sum(actions.column("num_records")).as_py()),
        "commit_files": sum(1 for f in log_files if f.name.endswith(".json") and f.name[0].isdigit()),
        "checkpoints": sum(1 for f in log_files if ".checkpoint." in f.name),
        "bytes": int(pa.compute.sum(actions.column("size_bytes")).as_py()),
        "seconds": round(time.perf_counter() - t0, 1),
    }
    if not quiet:
        print(f"generated {path}: {summary}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--path", default="data/kpi_events")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--rows-per-file", type=int, default=200)
    parser.add_argument("--checkpoint-interval", type=int, default=50)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    generate(args.path, args.days, args.hours, args.rows_per_file, args.checkpoint_interval, args.seed)


if __name__ == "__main__":
    main()
