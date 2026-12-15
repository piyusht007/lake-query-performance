# lake-query-performance

**Make dashboard queries over a Delta Lake table fast by reading less: cache the transaction log, skip files that can't match, cache the files you do read, and let DuckDB scan them.**

[![CI](https://github.com/piyusht007/lake-query-performance/actions/workflows/ci.yml/badge.svg)](https://github.com/piyusht007/lake-query-performance/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

> **All data here is synthetic.** The benchmark generates its own made-up KPI events, and the tests and CI run fully offline: **no cloud account, no credentials**. Every number in this README comes from running the benchmark in this repo.

📝 The longer story, with the reasoning behind each step, is in the article: **[BLOG.md](BLOG.md)**.

---

## What problem does this solve?

A [Delta Lake](https://delta.io) table is a folder of Parquet data files plus a `_delta_log/` folder that records which files are currently part of the table. When that table lives on cloud object storage, a "simple" dashboard query can be slow for reasons that have little to do with the data itself:

| What makes the query slow | What this repo does about it |
|---|---|
| Before reading any data, the engine has to **replay the log** (a checkpoint plus dozens of JSON commits) to learn which files are live | Replay it **once**, keep the result in memory, and on later queries only ask *"does version v+1 exist?"* |
| A query for 3 days of one region still **opens every file** | **Prune** files using the partition values and the per-file min/max stats that are already in the log |
| Every file is **one or more HTTP requests**, each with tens of milliseconds of latency | Fetch the remaining files **in parallel** and **cache** them locally. Data files never change, so the cache never goes stale |
| Engines that glob a directory can pick up **files that were deleted** from the table but not yet vacuumed | Give **DuckDB the exact file list** from the log, never a glob |

The repo is a small, readable benchmark that applies these ideas one at a time to the same query and measures what each one buys.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-dark.svg">
  <img src="docs/diagrams/architecture.svg" alt="A KPI query for three days, one region and three hours flows through four steps: 1) a snapshot built by replaying the Delta log from the newest checkpoint and kept in memory, refreshed with one 'does v+1 exist?' probe; 2) file pruning with partition values and min/max stats, which cuts 1,228 files to 9; 3) a parallel fetch into a local file cache; 4) a DuckDB scan of the pruned file list. Log reads and cache misses go to a simulated object store that adds 15 ms per request and counts requests and bytes. Results are checked against the delta-rs reader." width="100%">
</picture>

1. **Snapshot.** [`bench/delta_log_reader.py`](bench/delta_log_reader.py) finds the newest checkpoint, reads it, then replays only the JSON commits after it, reconciling `add` and `remove` actions. The result (the live files, their partition values and their min/max stats) is cached in memory.
2. **Prune files.** A file is skipped only when its partition values or stats *prove* it has no matching rows. Missing stats always keep the file. Only the columns the query needs are read.
3. **Fetch & cache.** The surviving files are fetched on a thread pool so request latency overlaps, and stored in a local cache keyed by path.
4. **Scan.** DuckDB runs the filter and `GROUP BY` over exactly those files.

<details>
<summary>The same flow as a Mermaid diagram</summary>

```mermaid
flowchart LR
    Q["KPI query<br/>(date range · region · hours)"] --> STRAT

    subgraph STRAT["bench/strategies.py (a → e, each adds one technique)"]
        direction TB
        SNAP["Snapshot cache<br/>replay _delta_log from newest checkpoint,<br/>refresh with one 'v+1 exists?' probe"]
        PRUNE["File pruning<br/>partition values → per-file min/max stats<br/>+ column projection"]
        FC["Local file cache<br/>immutable files keyed by path"]
        SNAP --> PRUNE --> FC
    end

    LOG["bench/delta_log_reader.py<br/>JSON commits + Parquet checkpoints<br/>add / remove reconciliation"] --> SNAP
    FC -->|"pruned file list (not a glob)"| DUCK[("DuckDB<br/>scan + aggregate")]
    DUCK --> RES["Result + metrics<br/>p50 · files · requests · bytes"]

    subgraph STORE["bench/object_store.py (simulated cloud storage)"]
        OS[("Local disk + injected<br/>LIST / GET / HEAD latency,<br/>request & byte counters")]
    end

    TABLE[("Delta table<br/>bench/generate_data.py<br/>338 commits · 1,228 small files")] --- OS
    LOG -. reads via .-> OS
    FC -. cache miss .-> OS
    REF["delta-rs reference reader"] -. verifies every result .-> RES
```

</details>

### Reading the Delta log

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/log-replay-dark.svg">
  <img src="docs/diagrams/log-replay.svg" alt="The _delta_log holds 338 JSON commits and a Parquet checkpoint every 50 commits. A cold query lists the log, reads checkpoint 299 and then fetches commits 300 to 337 in parallel: 40 log requests. Every later query sends one HEAD request for 00338.json; if it does not exist the cached snapshot is reused, otherwise only that commit is applied." width="100%">
</picture>

The first query pays for a full replay: **40 log requests** on the benchmark table. After that, each query costs **one** HEAD request to check whether a newer commit exists. Files removed by a DELETE or an OPTIMIZE stay on disk until VACUUM, so the log, not a directory listing, is the only correct source of the file list.

## Results

The benchmark builds a deliberately unhealthy synthetic table: 14 days × 4 regions with hourly appends, which gives **338 commits, 6 checkpoints and 1,228 small files (13.9 MB)**, plus a DELETE and a partial OPTIMIZE so `remove` actions are involved. It then runs one KPI query (3 days, one region, 3 hours) five ways. Each strategy adds one technique to the one above it, and every result is checked against [delta-rs](https://github.com/delta-io/delta-rs).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/strategy-ladder-dark.svg">
  <img src="docs/diagrams/strategy-ladder.svg" alt="Warm median query time with 15 ms simulated latency per request: (a) naive full scan 2,936 ms, 1,228 files, 1,268 requests; (b) partition pruning 320 ms, 72 files, 112 requests, 9.2x; (c) stats pruning and projection 183 ms, 9 files, 49 requests, 16.1x; (d) cached snapshot 60 ms, 9 files, 10 requests, 49.3x; (e) file cache and DuckDB 38 ms, 9 files, 1 request, 77.0x." width="100%">
</picture>

| strategy | warm p50, local disk | warm p50, 15 ms/request | files read | requests (warm) |
|---|---:|---:|---:|---:|
| (a) naive full scan | 1,206 ms | 2,936 ms (1.0×) | 1,228 / 1,228 | 1,268 |
| (b) + partition pruning | 109 ms | 320 ms (9.2×) | 72 / 1,228 | 112 |
| (c) + stats pruning & projection | 52 ms | 183 ms (16.1×) | 9 / 1,228 | 49 |
| (d) + cached snapshot | 17 ms | 60 ms (49.3×) | 9 / 1,228 | 10 |
| (e) + file cache & DuckDB | 25 ms | 38 ms (77.0×) | 9 / 1,228 | 1 |

What the numbers say:

- **Once storage is remote, the number of requests drives latency, not the number of rows.** Warm requests fall from 1,268 to 1, and the query time falls with them.
- **Latency changes the winner.** On local disk, (d) beats (e) because DuckDB's fixed per-query cost is larger than scanning 9 tiny files. Add 15 ms per request and (e) wins, because a warm query makes just 1 request.
- **The speedups are large because the baseline is naive on purpose** and the query prunes very well. See [Caveats](#caveats).

Full results, including cold runs, rows scanned and bytes fetched, are in [`docs/results.md`](docs/results.md) (raw data in [`docs/results.json`](docs/results.json)). Timings were measured on a Windows laptop with Python 3.12, DuckDB 2.0 and PyArrow 26, and vary by about ±20% between runs.

## Run it yourself

You need Python 3.10 or later. No cloud account is needed.

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

# Generate the table (~30 s) and run both scenarios.
# This rewrites docs/results.md, docs/results.json and docs/benchmark.png.
python -m bench.run_benchmark

# Options
python -m bench.run_benchmark --days 30 --runs 7          # bigger table, more repetitions
python -m bench.run_benchmark --latencies 0 10 30         # one scenario per simulated latency (ms)
python -m bench.run_benchmark --skip-generate             # reuse data/kpi_events
python -m bench.generate_data --path data/kpi_events      # only generate the table

# Redraw the README diagrams from docs/results.json
python docs/diagrams/build_svgs.py

# Tests and lint
pytest
ruff check . && ruff format --check .
```

### How cloud storage is simulated

Every strategy reads through [`bench/object_store.py`](bench/object_store.py), a thin "object store" over local disk. Each LIST, GET and HEAD can be charged a fixed delay (`--latencies`), and the store counts requests and bytes. Reads run on a thread pool (`--io-threads`, default 8) so the delays overlap the way concurrent object-store reads do.

## Repository layout

```text
lake-query-performance/
├── BLOG.md                      # the article
├── bench/
│   ├── delta_log_reader.py      # small Delta log reader: checkpoints, add/remove, stats pruning, snapshot cache
│   ├── object_store.py          # local "object store" with injected latency and request counting, local file cache
│   ├── generate_data.py         # synthetic partitioned Delta table with many commits and small files
│   ├── strategies.py            # strategies (a) to (e) plus the delta-rs reference
│   └── run_benchmark.py         # runs the scenarios, checks results, writes docs/results.*
├── tests/
│   ├── test_delta_log_reader.py # replay vs delta-rs, removes, checkpoints, log cleanup, refresh, pruning
│   └── test_strategies.py       # every strategy returns the same result as delta-rs
├── docs/
│   ├── results.md / results.json / benchmark.png   # generated by the benchmark
│   └── diagrams/                # README diagrams (light + dark) and their generator, build_svgs.py
├── .github/workflows/ci.yml     # ruff, pytest, a tiny benchmark run, diagram freshness check
├── requirements.txt / requirements-dev.txt / pyproject.toml
└── LICENSE
```

## The log reader

[`bench/delta_log_reader.py`](bench/delta_log_reader.py) is kept small on purpose so it is easy to read:

- It finds the newest **complete checkpoint** (single-file or multi-part) at or below the target version, reads its `add`, `metaData` and `protocol` rows, and replays only the JSON commits after it. Commits are fetched concurrently and applied strictly in order.
- It supports **time travel** (`replay(store, version=n)`) and still works after old JSON commits have been cleaned up by log retention.
- `prune_files` is **conservative**: a file is skipped only when partition values or min/max stats prove it has no matching row.
- `SnapshotCache` refreshes by probing for `version + 1` and applying only the new commits.

The tests compare it with `deltalake` (delta-rs) on active file sets, pruned query results, checkpoint versus no-checkpoint replay, and incremental versus full refresh.

## Caveats

- **Synthetic data, laptop scale.** About 14 MB in about 1.2k files. The benchmark shows *relative* effects and the mechanisms behind them, not production numbers.
- **The latency model is simple.** A fixed delay per request, with no bandwidth limit, throttling or tail latency, and whole-file GETs rather than ranged reads. Column projection saves more on real remote storage than this model shows.
- **The baseline is naive on purpose.** Strategy (a) reads everything so each technique's contribution is visible. Real engines already do some of this.
- **The reader is educational.** It does not support deletion vectors, column mapping, V2/sidecar checkpoints or change data feed, and it raises `UnsupportedTableError` rather than misread such tables. For real workloads use delta-rs, delta-kernel or DuckDB's `delta` extension, and apply the same ideas.
- **"Warm" means a steady-state dashboard** that reuses the snapshot and file caches. Cold numbers are in [`docs/results.md`](docs/results.md); (e)'s cold time includes DuckDB's first-query warm-up.
- **The delta-rs row is a correctness check**, not a tuned delta-rs/DataFusion query, so don't read it as a performance comparison.

## License

[MIT](LICENSE) © 2026 Piyush Tiwari