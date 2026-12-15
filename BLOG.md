# From 63 seconds to 19: making interactive queries over a Delta lake feel interactive

*Delta transaction-log replay, file pruning, and DuckDB over cloud object storage*

**Piyush Tiwari**

---

## TL;DR

Interactive KPI queries over a Delta Lake table on object storage (Azure Data Lake Storage in my case, but S3 and GCS behave the same way) were taking around a minute. Most of that time went into *working out which files to read*, not into reading data. I cached the transaction-log snapshot, refreshed it incrementally, pruned files with partition values and per-file min/max statistics, cached hot files locally, and ran the final scan with DuckDB. In a production-like workload, the median query went from **≈63 s to ≈19 s, about 3.4× faster**.

This post walks through how a Delta read works and why the naive version is slow, then covers each technique. The [companion benchmark](bench/) reproduces the same effects on a laptop with a synthetic table, so you can check every claim yourself.

---

## 1. The problem: "interactive" queries that aren't

The setup is common. An ingestion pipeline appends telemetry to a Delta table every few minutes. The table is partitioned by date (and here also by region). Analysts and dashboards then ask narrow questions, for example:

> *For region X over the last three days, what were the p95 latency and success rate of each KPI between 09:00 and 12:00?*

That query touches a tiny slice of the table, yet it took about a minute. Those questions came from people waiting on a dashboard, so a minute was far too slow.

When I profiled it, the query engine wasn't spending its time scanning Parquet. It was making hundreds or thousands of small, sequential round trips to object storage: reading the transaction log, listing directories, opening small files, and fetching footers. Each trip took only milliseconds, but together they added up to most of the minute.

To fix that, you need to know what a Delta read actually does.

## 2. Anatomy of a Delta table read

A Delta table is a directory of Parquet data files plus a `_delta_log/` directory that records which of those files make up the table at each version.

```text
kpi_events/
├── _delta_log/
│   ├── 00000000000000000000.json          ← commit 0 (protocol, metaData, add…)
│   ├── 00000000000000000001.json          ← commit 1 (add…)
│   ├── …
│   ├── 00000000000000000300.checkpoint.parquet  ← full state as of v300
│   ├── 00000000000000000301.json
│   ├── …
│   └── _last_checkpoint                    ← {"version": 300, …}
├── event_date=2026-01-01/region=emea/part-…parquet
├── event_date=2026-01-01/region=amer/part-…parquet
└── …
```

Each **commit** is a newline-delimited JSON file holding a list of *actions*:

| action | meaning |
|---|---|
| `protocol` | min reader/writer versions and table features |
| `metaData` | schema (as a JSON string), partition columns, table configuration |
| `add` | a data file becomes part of the table, with `partitionValues`, `size`, and a `stats` JSON blob |
| `remove` | a data file stops being part of the table (DELETE, UPDATE, MERGE, OPTIMIZE, overwrite…) |
| `commitInfo` | provenance only, ignored by readers |

The `stats` on an `add` action are what make file skipping possible:

```json
{"numRecords": 200,
 "minValues": {"hour": 9,  "kpi": "availability", "latency_ms": 41.2},
 "maxValues": {"hour": 9,  "kpi": "throughput",   "latency_ms": 212.9},
 "nullCount": {"hour": 0,  "kpi": 0,              "latency_ms": 0}}
```

Every *N* commits (the `delta.checkpointInterval`, 100 by default in many writers), a **checkpoint** is written: a Parquet file holding the *reconciled* table state at that version, meaning all live `add` actions plus the current `metaData` and `protocol`. With a checkpoint, a reader doesn't have to replay the table's whole history.

To read version *v*, a reader:

```mermaid
flowchart LR
    A[LIST _delta_log/] --> B{newest checkpoint ≤ v?}
    B -- yes --> C[GET checkpoint parquet]
    B -- no --> D[start from commit 0]
    C --> E[GET each commit JSON after the checkpoint, up to v]
    D --> E
    E --> F[replay: add → insert, remove → delete]
    F --> G[active file set + schema + stats]
    G --> H[prune files using the query predicate]
    H --> I[GET footers / column chunks of surviving files]
    I --> J[filter, project, aggregate]
```

Steps A through G build the **snapshot**, which is pure metadata. Only steps H through J have anything to do with the query.

## 3. Why the naive read is slow

On local disk, every box in that diagram is cheap. On object storage, each one is at least one HTTP request, usually with **10–50 ms of latency**, and often several requests per file (a HEAD, a ranged GET for the footer, then GETs for column chunks). Four problems stack on top of each other.

**1. Log replay on every query.** A stateless query service rebuilds the snapshot from scratch each time: it LISTs the log, reads the checkpoint (which can be tens of MB on a big table), and reads every commit since then. With frequent appends and a checkpoint every 100 commits, that can mean up to 99 small sequential GETs before the engine even knows which files exist.

**2. Listing.** Object-store LIST is paginated (1,000 keys per page) and slow. Some engines and older code paths still list data directories to discover files, which is both slow and *wrong* for Delta, because files that were logically removed are still physically present until VACUUM runs.

**3. Small files.** Streaming or micro-batch writers produce one small file per partition per batch. Thousands of 50 KB files cost far more than a few hundred 128 MB files with the same rows, because the per-request latency, not bandwidth, dominates.

**4. Remote I/O for repeated questions.** Dashboards ask the *same shape* of question over and over. Without any caching, every refresh pays the full remote cost again for data that hasn't changed. Delta data files are **immutable**, which makes them ideal to cache.

There's also a fifth, subtler problem. Engines that receive only a *path* (for example `read_parquet('abfss://…/**/*.parquet')`) can't use Delta statistics at all. They have to open every file's footer to discover row-group stats, which costs more round trips.

## 4. The techniques

None of these ideas is new. The improvement came from applying all of them together and measuring each one.

```mermaid
flowchart TB
    subgraph Before["Before: stateless, per query"]
        direction LR
        b1[LIST log] --> b2[read checkpoint] --> b3[read N commits] --> b4[open every file<br/>in matching partitions] --> b5[scan all columns]
    end
    subgraph After["After: cached snapshot + pruning + local cache"]
        direction LR
        a1[probe for v+1<br/>1 request] --> a2[prune with partition<br/>values + min/max stats<br/>in memory] --> a3[fetch only surviving files<br/>through a local file cache] --> a4[DuckDB scans only<br/>needed columns]
    end
    Before -.-> After
```

### 4.1 Cache the snapshot and refresh it incrementally

A snapshot is just a dictionary of `path → AddFile(partitionValues, size, stats)` plus the schema. Keep it in memory for each table. When a query arrives, check whether the next version exists:

```mermaid
sequenceDiagram
    participant Q as Query
    participant C as Snapshot cache (v=337)
    participant S as Object store
    Q->>C: get()
    C->>S: HEAD _delta_log/…338.json
    S-->>C: 404
    C-->>Q: snapshot v337 (no replay)
    Note over C,S: later, after a writer commits v338
    Q->>C: get()
    C->>S: HEAD …338.json
    S-->>C: 200
    C->>S: GET …338.json
    C->>C: apply add/remove actions
    C->>S: HEAD …339.json → 404
    C-->>Q: snapshot v338
```

In steady state, building the snapshot costs **one request** instead of `1 LIST + checkpoint + N commits`. Correctness holds because Delta commits are immutable and applied strictly in version order. You can also cap staleness, for example "probe at most every 30 s", if your dashboards tolerate it.

### 4.2 Use checkpoints properly (and keep them healthy)

When you *do* replay from scratch (cold start or a new process), start from the newest complete checkpoint at or below the target version, not from commit 0. Use `_last_checkpoint` to find it without listing everything. In the benchmark table, replay with a checkpoint reads 49 objects instead of 338.

Two operational notes:

- If writers commit very often, a **smaller checkpoint interval** shortens the cold-start tail.
- Log retention (`delta.logRetentionDuration`) eventually deletes old JSON commits. After that, a reader that ignores checkpoints simply fails. The benchmark includes a test for exactly this case.

### 4.3 Prune by partition values, then by min/max statistics

With the snapshot in memory, file skipping is a loop over Python objects with no I/O at all:

1. **Partition pruning.** `event_date IN (…) AND region = 'emea'` is checked against `partitionValues`. This removes most of the table.
2. **Stats pruning.** For `hour BETWEEN 9 AND 11`, keep a file only if `min(hour) ≤ 11 AND max(hour) ≥ 9`. Because the writer appends by time, each file covers a narrow hour range, so this check is very selective.

The rule is to be **conservative**. A file is skipped only when its statistics *prove* it can't contain a match. Missing stats, unparseable stats, or columns without stats all mean "keep the file". The benchmark checks every pruned result against delta-rs to guard this property.

### 4.4 Read only what the query needs

The query uses 5 of 9 columns. Asking the Parquet reader for only those columns skips the decoding of wide string payloads entirely. On real object storage, ranged reads of only the needed column chunks also cut the bytes moved over the network.

### 4.5 Cache data files locally

Delta data files never change once written. A file's path is therefore a perfect cache key, and **no invalidation logic is needed**: the snapshot already tells you which files are live. A read-through disk cache (local NVMe or a RAM disk) turns repeat dashboard queries into zero remote requests. Eviction can be plain LRU by size.

### 4.6 Let DuckDB do the scan, but hand it the file list

DuckDB is excellent at vectorized Parquet scans and aggregation, but if you point it at a directory glob, it must list the directory and read every footer, and it can't see Delta stats or `remove` actions. The pattern that worked:

```sql
-- file list comes from the pruned snapshot, partition values are joined back
SELECT p.region, f.kpi, count(*), avg(f.latency_ms), …
FROM read_parquet([...pruned local paths...], filename = true) AS f
JOIN parts AS p ON f.filename = p.local_path
WHERE f.hour BETWEEN 9 AND 11
GROUP BY ALL;
```

The Delta-aware code decides *which* files to read, and DuckDB decides *how* to read them. Keep one long-lived DuckDB connection: opening a new connection per query cost more than the query itself in my measurements. DuckDB's own `delta` extension (built on delta-kernel) is a good alternative when you don't need custom caching. The point is the same either way: don't make the SQL engine rediscover the table from the filesystem.

### 4.7 Fix the table layout: compaction and Z-order

Every technique above works around a table full of small files. The lasting fix is upstream:

- **Compaction (`OPTIMIZE`)** merges small files into large ones, cutting per-file overhead. Run it on partitions that have stopped receiving writes, such as yesterday's date.
- **Z-ordering or clustering** on frequently filtered columns (here `hour` and `kpi`) makes min/max ranges tighter, so stats pruning skips more.

There's a trade-off. Compaction rewrites files, which invalidates their entries in your local file cache and produces `remove` actions that every reader has to replay. Schedule it, don't run it continuously.

## 5. Results

### Production-like workload

On the real read path, which had historical KPI queries over a partitioned Delta table on ADLS with continuous appends, the combined changes moved the median interactive query from **≈63 s to ≈19 s (~3.4× faster)**. Almost all of the gain came from doing less: fewer log reads, fewer files opened, fewer bytes decoded, and fewer repeat fetches. The per-row work barely changed.

The remaining ~19 s was mostly genuinely necessary scanning of large, already-pruned partitions for wide date ranges. That's the part compaction and clustering address next. It's a different kind of problem from metadata overhead.

### Reproducible benchmark

The repo's benchmark builds a deliberately unhealthy table: 14 days × 24 hourly commits × 4 regions, which gives **338 commits, 6 checkpoints, 1,228 small files**, plus a DELETE and a partial OPTIMIZE so that `remove` actions are involved. It runs the same query five ways, each step adding one technique, and checks every result against delta-rs. Full table: [`docs/results.md`](docs/results.md).

![benchmark chart](docs/benchmark.png)

| strategy | local disk | 15 ms/request simulated object store | files scanned | requests (warm) |
|---|---:|---:|---:|---:|
| (a) naive full scan | 1,206 ms | 2,936 ms | 1,228 | 1,268 |
| (b) + partition pruning | 109 ms | 320 ms | 72 | 112 |
| (c) + stats pruning & projection | 52 ms | 183 ms | 9 | 49 |
| (d) + cached snapshot | 17 ms | 60 ms | 9 | 10 |
| (e) + file cache & DuckDB | 25 ms | 38 ms | 9 | 1 |

How to read these numbers:

- The synthetic speedups (roughly 50–77×) are **much larger** than the production 3.4× for two reasons. The baseline (a) is naive on purpose, and the query is ideal for pruning. In production the starting point already did some partition pruning, and the queries covered wider ranges.
- **Latency changes the ranking.** On local disk, (d) beats (e) because DuckDB's fixed per-query overhead is larger than the nine tiny files it scans. Add 15 ms per request and (e) wins, because it makes one request instead of ten. Always benchmark with realistic storage latency.
- **Request count tracks wall-clock time.** In the simulated object-storage run, the warm request count drops from 1,268 to 1 across the steps, and the query time drops with it. Count requests first and measure seconds second.

## 6. Lessons learned

1. **Profile requests, not just CPU.** The flame graph looked idle because the process spent its time waiting on the network. Counting LIST, GET, and HEAD calls for each query showed what was going on.
2. **Metadata is data.** At scale, the Delta log is a dataset of its own. Treat its snapshot like any other hot dataset: cache it, refresh it incrementally, and monitor its size.
3. **Skip files using stats you already have.** Statistics are already in the log. Engines that only see a path can't use them, so give them a file list.
4. **Immutability makes caching easy.** Immutable data files and an append-only log mean the cache never has to be invalidated by guesswork.
5. **Be conservative in pruning.** Pruning that is wrong even rarely is worse than no pruning. Keep files whenever stats are missing or ambiguous, and test against a reference reader.
6. **Fix the layout eventually.** Caching hides the small-file problem without solving it. Compaction and clustering are what keep the fast path fast as data grows.
7. **Benchmark with injected latency.** Local-disk benchmarks reward CPU tricks and hide I/O wins. A simple per-request delay made the local results line up with production behavior.

## 7. Try it yourself

```bash
git clone https://github.com/piyusht007/lake-query-performance
cd lake-query-performance
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python -m bench.run_benchmark              # writes docs/results.md and docs/benchmark.png
pytest                                     # log-replay reader tests
```

The log-replay reader is under 450 lines of Python ([`bench/delta_log_reader.py`](bench/delta_log_reader.py)) and is written to be read. It doesn't support deletion vectors, column mapping, or V2 checkpoints, and it refuses such tables instead of misreading them. In production, use a maintained implementation such as delta-rs, delta-kernel, or DuckDB's `delta` extension, and keep the *ideas*: cache the snapshot, prune with stats, cache immutable files, and let a fast engine scan only what survives.

---

*The production numbers are from my own work on a historical-analytics read path. They are rounded and described only in general terms. No internal system names, data, or customer information appear in this post or the repo.*
