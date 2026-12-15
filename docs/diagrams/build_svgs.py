"""Build the README diagrams as hand-laid-out SVG (light + dark variants).

Run from the repo root:  python docs/diagrams/build_svgs.py
The numbers in these diagrams are read from docs/results.json, which is written by
`python -m bench.run_benchmark`; none of them are typed in by hand.
"""

from __future__ import annotations

import json
from pathlib import Path
from xml.sax.saxutils import escape

OUT = Path(__file__).parent
RESULTS = OUT.parent / "results.json"

SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, 'Liberation Mono', monospace"

THEMES = {
    "light": {
        "bg": "#ffffff",
        "border": "#d0d7de",
        "fg": "#1f2328",
        "muted": "#59636e",
        "arrow": "#59636e",
        "track": "#f6f8fa",
        "query": ("#e7f0fd", "#0550ae"),
        "log": ("#d8f6f6", "#0b6e78"),
        "prune": ("#fff1e5", "#bc4c00"),
        "fetch": ("#fbefff", "#8250df"),
        "duck": ("#fff8c5", "#7d4e00"),
        "store": ("#f6f8fa", "#424a53"),
        "good": ("#dafbe1", "#1a7f37"),
        "bad": ("#ffebe9", "#cf222e"),
        "chips": {
            "delta": ("#d8f6f6", "#0b6e78"),
            "duckdb": ("#fff8c5", "#7d4e00"),
            "arrow": ("#fff1e5", "#bc4c00"),
            "python": ("#e7f0fd", "#0550ae"),
            "rust": ("#fbefff", "#8250df"),
            "store": ("#f0f3f6", "#24292f"),
            "cache": ("#dafbe1", "#1a7f37"),
        },
    },
    "dark": {
        "bg": "#0d1117",
        "border": "#30363d",
        "fg": "#e6edf3",
        "muted": "#9198a1",
        "arrow": "#9198a1",
        "track": "#161b22",
        "query": ("#0c2140", "#58a6ff"),
        "log": ("#0b3036", "#56d4dd"),
        "prune": ("#3d1d00", "#ffa657"),
        "fetch": ("#2b1a4a", "#d2a8ff"),
        "duck": ("#3b2f00", "#e3b341"),
        "store": ("#161b22", "#c9d1d9"),
        "good": ("#0f2419", "#3fb950"),
        "bad": ("#3a1418", "#ff7b72"),
        "chips": {
            "delta": ("#0b3036", "#56d4dd"),
            "duckdb": ("#3b2f00", "#e3b341"),
            "arrow": ("#3d1d00", "#ffa657"),
            "python": ("#0c2140", "#79c0ff"),
            "rust": ("#2b1a4a", "#d2a8ff"),
            "store": ("#21262d", "#e6edf3"),
            "cache": ("#0f2419", "#3fb950"),
        },
    },
}

# Engine / tool chips: key -> (label, palette, width in px).
CHIPS = {
    "deltalog": ("Delta log", "delta", 84),
    "checkpoint": ("Parquet checkpoint", "delta", 150),
    "duckdb": ("DuckDB", "duckdb", 72),
    "pyarrow": ("PyArrow", "arrow", 76),
    "stats": ("min/max stats", "arrow", 116),
    "python": ("Python", "python", 66),
    "threads": ("parallel fetch", "python", 116),
    "deltars": ("delta-rs", "rust", 76),
    "store": ("object store", "store", 106),
    "cache": ("file cache", "cache", 88),
    "snapcache": ("snapshot cache", "cache", 124),
}
LEGEND = ["deltalog", "pyarrow", "duckdb", "deltars", "threads", "cache", "store"]


def _est(s: str, mono: bool, size: float = 13) -> float:
    """Generous text-width estimate, used only to space chips and text."""
    per = size * (0.6 if mono else 0.53)
    return round(sum(per * 1.4 if ord(ch) > 0x2000 else per for ch in s), 2)


class Svg:
    def __init__(self, w: int, h: int, t: dict, title: str):
        self.w, self.h, self.t, self.title = w, h, t, title
        self.parts: list[str] = []

    def add(self, s: str) -> None:
        self.parts.append(s)

    def rect(self, x, y, w, h, fill, stroke=None, rx=10, sw=1.5, dash=None):
        st = f' stroke="{stroke}" stroke-width="{sw}"' if stroke else ""
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(
            f'<rect x="{round(x, 2)}" y="{round(y, 2)}" width="{round(w, 2)}" height="{round(h, 2)}" '
            f'rx="{rx}" fill="{fill}"{st}{da}/>'
        )

    def text(self, x, y, s, size=14, weight=400, fill=None, anchor="start", mono=False):
        fam = MONO if mono else SANS
        self.add(
            f'<text x="{round(x, 2)}" y="{round(y, 2)}" font-family="{escape(fam, {chr(39): "&apos;"})}" '
            f'font-size="{size}" font-weight="{weight}" fill="{fill or self.t["fg"]}" '
            f'text-anchor="{anchor}" xml:space="preserve">{escape(s)}</text>'
        )

    def lines(self, x, y, items, size=13, lh=19, anchor="middle", fill=None):
        """items: str (sans) or (str, dict(mono/weight/fill/size))."""
        for i, it in enumerate(items):
            s, kw = (it, {}) if isinstance(it, str) else it
            self.text(
                x,
                y + i * lh,
                s,
                size=kw.get("size", size),
                weight=kw.get("weight", 400),
                fill=kw.get("fill", fill),
                anchor=anchor,
                mono=kw.get("mono", False),
            )

    def line(self, x1, y1, x2, y2, color=None, sw=2, dash=None, head=True):
        c = color or self.t["arrow"]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        mk = ' marker-end="url(#ah)"' if head else ""
        self.add(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{c}" stroke-width="{sw}"{da}{mk}/>')

    def path(self, d, color=None, dash=None, head=True):
        c = color or self.t["arrow"]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        mk = ' marker-end="url(#ah)"' if head else ""
        self.add(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="2"{da}{mk}/>')

    def badge(self, cx, cy, label, color, r=13):
        self.add(f'<circle cx="{cx}" cy="{cy}" r="{r}" fill="{color}"/>')
        self.text(cx, cy + 5, label, size=13.5, weight=700, fill=self.t["bg"], anchor="middle")

    def header(self, title, subtitle):
        self.text(24, 38, title, size=21, weight=700)
        self.text(24, 62, subtitle, size=14, fill=self.t["muted"])

    def chip(self, x, y, key) -> float:
        """Draw a tool chip with its text baseline at y; return the right edge."""
        label, pal, w = CHIPS[key]
        fill, accent = self.t["chips"][pal]
        self.rect(x, y - 15, w, 21, fill, accent, rx=10.5, sw=1.2)
        self.text(x + w / 2, y, label, size=12.5, weight=700, fill=accent, anchor="middle")
        return x + w

    def chips(self, keys, y, center, gap=6):
        total = sum(CHIPS[k][2] for k in keys) + gap * (len(keys) - 1)
        x = center - total / 2
        for k in keys:
            x = self.chip(x, y, k) + gap

    def pill(self, cx, y, w, label, key, size=12.5):
        fill, accent = self.t[key]
        self.rect(cx - w / 2, y - 15, w, 22, fill, accent, rx=11, sw=1.2)
        self.text(cx, y, label, size=size, weight=700, fill=accent, anchor="middle")

    def legend(self, x, y, keys=None, caption="Engines & tools:"):
        self.text(x, y, caption, size=13, weight=700, fill=self.t["muted"])
        x += _est(caption, False) + 10
        for k in keys or LEGEND:
            x = self.chip(x, y, k) + 7

    def render(self) -> str:
        t = self.t
        return (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" '
            f'viewBox="0 0 {self.w} {self.h}" role="img" aria-label="{escape(self.title)}">\n'
            f"<title>{escape(self.title)}</title>\n"
            f'<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" '
            f'markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" '
            f'fill="{t["arrow"]}"/></marker></defs>\n'
            f'<rect x="0.75" y="0.75" width="{self.w - 1.5}" height="{self.h - 1.5}" rx="14" '
            f'fill="{t["bg"]}" stroke="{t["border"]}" stroke-width="1.5"/>\n' + "\n".join(self.parts) + "\n</svg>\n"
        )


def card(s: Svg, x, y, w, h, key, title, body, chips=(), top=60, lh=19, size=13):
    band, accent = s.t[key]
    s.rect(x, y, w, h, band, accent, rx=12)
    s.add(f'<rect x="{x}" y="{y}" width="{w}" height="6" rx="3" fill="{accent}"/>')
    s.text(x + w / 2, y + 32, title, size=15, weight=700, anchor="middle")
    s.lines(x + w / 2, y + top, body, size=size, lh=lh)
    for i, row in enumerate(chips):
        s.chips(row, y + h - 16 - 28 * (len(chips) - 1 - i), x + w / 2)


def mono(s: str, size=11.5, **kw):
    return (s, {"mono": True, "size": size} | kw)


def bold(s: str, **kw):
    return (s, {"weight": 700} | kw)


def load_results() -> dict:
    return json.loads(RESULTS.read_text(encoding="utf-8"))


def fmt_int(n: float) -> str:
    return f"{int(n + 0.5):,}"


def remote_scenario(res: dict) -> dict:
    return max(res["scenarios"], key=lambda s: s["latency_ms"])


# --------------------------------------------------------------------------- 1
def architecture(t: dict, res: dict) -> Svg:
    ds = res["dataset"]
    remote = remote_scenario(res)
    rows = {r["key"]: r for r in remote["rows"]}
    e = rows["e"]
    s = Svg(1000, 618, t, "How a KPI query runs: cached Delta log snapshot, file pruning, parallel fetch, DuckDB")
    s.header(
        "How a KPI query runs (strategy e)",
        "Work out which files to read from the Delta log, fetch only those, and let DuckDB scan them",
    )
    y, h, w, gap = 96, 262, 172, 21
    xs = [20 + i * (w + gap) for i in range(5)]
    mid = y + 118
    m = t["muted"]
    stages = [
        (
            "query",
            "KPI query",
            [
                "a dashboard asks for",
                "a date range, a region",
                "and a few hours",
                "",
                mono("event_date IN (3 days)"),
                mono("region = 'emea'"),
                mono("hour BETWEEN 9 AND 11"),
            ],
            [["python"]],
        ),
        (
            "log",
            "1 · Snapshot",
            [
                "replay the _delta_log",
                "from the newest checkpoint",
                "once, keep it in memory",
                "",
                "later queries only ask",
                bold("“does v+1 exist?”"),
                ("1 request when unchanged", {"fill": m}),
            ],
            [["deltalog"], ["snapcache"]],
        ),
        (
            "prune",
            "2 · Prune files",
            [
                "partition values first,",
                "then per-file min/max",
                "stats from the log",
                "",
                bold(f"{fmt_int(ds['active_files'])} → {e['files_scanned']} files"),
                "and only the columns",
                "the query needs",
            ],
            [["stats"]],
        ),
        (
            "fetch",
            "3 · Fetch & cache",
            [
                f"GET the {e['files_scanned']} files on a",
                "thread pool so request",
                "latency overlaps",
                "",
                "data files never change,",
                "so cache them locally",
                "keyed by path",
            ],
            [["threads"], ["cache"]],
        ),
        (
            "duck",
            "4 · Scan",
            [
                "DuckDB reads the",
                bold("pruned file list,"),
                "not a directory glob",
                "",
                mono(f"read_parquet([{e['files_scanned']} paths])"),
                "filter on hour, then",
                "GROUP BY region, kpi",
            ],
            [["duckdb"]],
        ),
    ]
    for x, (key, title, body, chips) in zip(xs, stages, strict=True):
        card(s, x, y, w, h, key, title, body, chips=chips)
    for x in xs[:-1]:
        s.line(x + w + 2, mid, x + w + gap - 3, mid)

    # Simulated object store spanning the first four columns.
    sy, sh = 400, 122
    sx, sw = xs[0], xs[3] + w - xs[0]
    fill, accent = t["store"]
    s.rect(sx, sy, sw, sh, fill, accent, rx=12, dash="6 4")
    s.text(sx + 16, sy + 26, "Simulated object store", size=15, weight=700)
    s.text(
        sx + 16 + _est("Simulated object store", False, 15) + 12,
        sy + 26,
        "bench/object_store.py",
        size=12.5,
        mono=True,
        fill=m,
    )
    s.chip(sx + sw - CHIPS["store"][2] - 14, sy + 25, "store")
    inner = (sw - 16 * 3) / 2
    boxes = [
        (
            "Synthetic Delta table on local disk",
            [
                f"{fmt_int(ds['commit_files'])} JSON commits · {ds['checkpoints']} checkpoints",
                f"{fmt_int(ds['active_files'])} small Parquet files · {ds['bytes'] / 1e6:.1f} MB",
            ],
        ),
        (
            "Injected latency + counters",
            [
                f"{remote['latency_ms']:.0f} ms added to every LIST / GET / HEAD",
                "requests and bytes counted per query",
            ],
        ),
    ]
    for i, (title, body) in enumerate(boxes):
        bx = sx + 16 + i * (inner + 16)
        s.rect(bx, sy + 40, inner, 68, t["bg"], t["border"], rx=8, sw=1.2)
        s.text(bx + 12, sy + 62, title, size=13, weight=700)
        s.lines(bx + 12, sy + 82, body, size=12.5, lh=18, anchor="start", fill=m)

    # Reads that hit the store.
    for x, label in [(xs[1], "LIST + GET log files"), (xs[3], "GET on cache miss")]:
        cx = x + w / 2
        s.line(cx, y + h + 2, cx, sy - 3, dash="5 4")
        s.text(cx + 8, y + h + 26, label, size=12, fill=m)

    # Result + reference, under the DuckDB column.
    rx = xs[4]
    good_fill, good = t["good"]
    s.line(rx + w / 2, y + h + 2, rx + w / 2, sy - 3)
    s.rect(rx, sy, w, 76, good_fill, good, rx=12)
    s.text(rx + w / 2, sy + 26, "Result + metrics", size=14.5, weight=700, anchor="middle")
    s.lines(rx + w / 2, sy + 47, ["p50 · files · requests", "bytes fetched"], size=12.5, lh=18, fill=m)
    ry = sy + 104
    s.rect(rx, ry, w, 66, t["chips"]["rust"][0], t["chips"]["rust"][1], rx=12, dash="6 4")
    s.text(rx + w / 2, ry + 25, "Reference reader", size=14, weight=700, anchor="middle")
    s.chip(rx + (w - CHIPS["deltars"][2]) / 2, ry + 51, "deltars")
    s.line(rx + w / 2, ry - 2, rx + w / 2, sy + 79, dash="5 4")
    s.text(rx + w / 2 + 8, ry - 9, "must match", size=12, fill=m)

    s.text(
        24,
        sy + sh + 34,
        f"Warm, at {remote['latency_ms']:.0f} ms per request: {e['warm_requests']} request and "
        f"{e['warm_median_ms']:.0f} ms p50, versus {fmt_int(rows['a']['warm_requests'])} requests and "
        f"{fmt_int(rows['a']['warm_median_ms'])} ms for a naive full scan of the same table.",
        size=13,
        fill=m,
    )
    s.legend(24, 596)
    return s


# --------------------------------------------------------------------------- 2
def log_replay(t: dict, res: dict) -> Svg:
    ds = res["dataset"]
    latest = ds["version"]
    interval = 50
    cp = (latest + 1) // interval * interval - 1
    tail = latest - cp
    s = Svg(1000, 560, t, "Delta log replay from the newest checkpoint, then incremental refresh with one probe")
    s.header(
        "Reading the Delta log: replay once, then refresh with one probe",
        "The log, not a directory listing, says which Parquet files are live",
    )
    m = t["muted"]
    log_fill, log_acc = t["log"]
    probe_acc = t["good"][1]

    s.text(24, 104, "_delta_log/", size=14, weight=700, mono=True)
    s.chip(130, 104, "deltalog")
    s.text(
        130 + CHIPS["deltalog"][2] + 10,
        104,
        f"{fmt_int(ds['commit_files'])} JSON commits, a Parquet checkpoint every {interval} commits",
        size=13,
        fill=m,
    )
    tiles = [
        ("00000.json", "skip"),
        ("…", "gap"),
        (f"{cp - 1:05d}.json", "skip"),
        (f"{cp:05d}.checkpoint", "cp"),
        (f"{cp + 1:05d}.json", "read"),
        ("…", "gap"),
        (f"{latest:05d}.json", "read"),
        (f"{latest + 1:05d}.json ?", "probe"),
    ]
    widths = {"skip": 104, "gap": 36, "cp": 158, "read": 104, "probe": 128}
    x, ty, th = 24, 124, 46
    pos = {}
    for label, kind in tiles:
        tw = widths[kind]
        if kind == "gap":
            s.text(x + tw / 2, ty + 29, "…", size=18, weight=700, fill=m, anchor="middle")
        else:
            if kind == "skip":
                s.rect(x, ty, tw, th, t["track"], t["border"], rx=8, sw=1.2)
                fc = m
            elif kind == "cp":
                s.rect(x, ty, tw, th, log_fill, log_acc, rx=8, sw=2.2)
                fc = log_acc
            elif kind == "read":
                s.rect(x, ty, tw, th, log_fill, log_acc, rx=8, sw=1.2)
                fc = t["fg"]
            else:
                s.rect(x, ty, tw, th, t["bg"], probe_acc, rx=8, sw=1.5, dash="5 4")
                fc = probe_acc
            s.text(x + tw / 2, ty + 28, label, size=12, weight=700, mono=True, fill=fc, anchor="middle")
        pos[label] = (x, tw)
        x += tw + 8

    def bracket(x1, x2, yb, label, color):
        s.path(f"M{x1},{yb - 8} L{x1},{yb} L{x2},{yb} L{x2},{yb - 8}", color=color, head=False)
        s.text((x1 + x2) / 2, yb + 20, label, size=12.5, weight=700, fill=color, anchor="middle")

    a0 = pos["00000.json"][0]
    a1 = sum(pos[f"{cp - 1:05d}.json"])
    bracket(a0, a1, 186, "never read: covered by the checkpoint", m)
    c0 = pos[f"{cp:05d}.checkpoint"][0]
    c1 = sum(pos[f"{latest:05d}.json"])
    bracket(c0, c1, 186, f"cold: 1 checkpoint + {tail} commits, fetched in parallel", log_acc)
    p0, pw = pos[f"{latest + 1:05d}.json ?"]
    bracket(p0, p0 + pw, 186, "warm probe", probe_acc)

    lanes = [
        (
            "COLD · first query",
            "log",
            [
                ("LIST", "_delta_log/", "find the newest complete checkpoint"),
                ("GET", f"{cp:05d}.checkpoint", "add / metaData / protocol rows"),
                (f"GET×{tail}", f"{cp + 1:05d}…{latest:05d}", "apply add / remove in order"),
            ],
            f"{2 + tail} log requests",
        ),
        (
            "WARM · every later query",
            "good",
            [
                ("HEAD", f"{latest + 1:05d}.json", "does the next version exist?"),
                ("no", "", "reuse the cached snapshot as it is"),
                ("yes", "", "apply only that commit, then probe again"),
            ],
            "1 log request",
        ),
    ]
    ly, lh, lw = 240, 200, 466
    for i, (title, key, steps, total) in enumerate(lanes):
        lx = 24 + i * (lw + 20)
        fill, acc = t[key]
        s.rect(lx, ly, lw, lh, fill, acc, rx=12)
        s.add(f'<rect x="{lx}" y="{ly}" width="{lw}" height="6" rx="3" fill="{acc}"/>')
        s.text(lx + 18, ly + 34, title, size=14.5, weight=700, fill=acc)
        s.pill(lx + lw - 80, ly + 33, 136, total, key)
        for j, (verb, obj, note) in enumerate(steps):
            yy = ly + 74 + j * 40
            s.rect(lx + 18, yy - 17, 70, 26, t["bg"], acc, rx=6, sw=1.2)
            s.text(lx + 53, yy + 1, verb, size=12.5, weight=700, mono=True, fill=acc, anchor="middle")
            if obj:
                s.text(lx + 100, yy + 1, obj, size=12.5, weight=700, mono=True)
                s.text(lx + 100 + _est(obj, True, 12.5) + 10, yy + 1, note, size=12.5, fill=m)
            else:
                s.text(lx + 100, yy + 1, note, size=13)
        if i == 0:
            s.text(lx + 18, ly + lh - 16, "→ snapshot in memory:", size=12.5, weight=700, fill=acc)
            s.text(lx + 172, ly + lh - 16, "files · partition values · min/max stats", size=12.5, fill=m)
        else:
            s.text(
                lx + 18,
                ly + lh - 16,
                "→ the same snapshot, checked against the latest version",
                size=12.5,
                weight=700,
                fill=acc,
            )

    s.text(
        24,
        476,
        f"Snapshot: {fmt_int(ds['active_files'])} active files after applying the remove actions from a DELETE and a "
        "partial OPTIMIZE. Removed files stay",
        size=13,
        fill=m,
    )
    s.text(
        24,
        496,
        "on disk until VACUUM, so listing the data directory instead of reading the log would return the wrong files.",
        size=13,
        fill=m,
    )
    s.legend(24, 536, ["deltalog", "checkpoint", "snapcache", "python"])
    return s


# --------------------------------------------------------------------------- 3
def ladder(t: dict, res: dict) -> Svg:
    remote = remote_scenario(res)
    local = min(res["scenarios"], key=lambda s: s["latency_ms"])
    rows = remote["rows"]
    local_ms = {r["key"]: r["warm_median_ms"] for r in local["rows"]}
    adds = {
        "a": ("naive full scan", "replay the whole log, read every file and column"),
        "b": ("+ partition pruning", "skip files by event_date and region"),
        "c": ("+ stats pruning & projection", "skip by min/max hour, read only needed columns"),
        "d": ("+ cached snapshot", "no log replay, just one “v+1?” probe"),
        "e": ("+ file cache & DuckDB", "cached local files, scanned by DuckDB"),
    }
    lat = remote["latency_ms"]
    s = Svg(1000, 500, t, f"Each strategy adds one technique: warm query time at {lat:.0f} ms per request")
    s.header(
        "Each step adds one technique",
        f"Warm p50 with {lat:.0f} ms simulated latency per request. Same query, same synthetic table, "
        "every result checked against delta-rs.",
    )
    m = t["muted"]
    top = 112
    s.text(68, top - 10, "strategy", size=12.5, weight=700, fill=m)
    bx, bw = 400, 220
    s.text(bx, top - 10, f"warm p50 at {lat:.0f} ms/request", size=12.5, weight=700, fill=m)
    cols = [(752, "files read"), (846, "requests"), (936, "speedup")]
    for cx, label in cols:
        s.text(cx, top - 10, label, size=12.5, weight=700, fill=m, anchor="middle")
    peak = max(r["warm_median_ms"] for r in rows)
    palette = ["bad", "prune", "fetch", "log", "good"]
    rh = 62
    for i, r in enumerate(rows):
        y = top + i * rh
        name, what = adds[r["key"]]
        fill, acc = t[palette[i]]
        if i % 2 == 0:
            s.rect(16, y, 968, rh - 4, t["track"], None, rx=8)
        s.badge(42, y + 29, r["key"], acc)
        s.text(68, y + 24, name, size=14, weight=700)
        s.text(68, y + 44, what, size=12.5, fill=m)
        width = max(3.0, bw * r["warm_median_ms"] / peak)
        s.rect(bx, y + 11, width, 20, fill, acc, rx=5, sw=1.2)
        s.text(bx + width + 8, y + 26, f"{fmt_int(r['warm_median_ms'])} ms", size=13, weight=700)
        s.text(bx, y + 49, f"local disk, no latency: {fmt_int(local_ms[r['key']])} ms", size=11.5, fill=m)
        s.text(cols[0][0], y + 34, fmt_int(r["files_scanned"]), size=14, weight=700, anchor="middle")
        s.text(cols[1][0], y + 34, fmt_int(r["warm_requests"]), size=14, weight=700, anchor="middle")
        s.pill(cols[2][0], y + 34, 72, f"{r['speedup_vs_a']:.1f}×", palette[i] if i else "store")
    s.text(
        24,
        top + 5 * rh + 22,
        f"Files read out of {fmt_int(rows[0]['files_active'])} active files. Requests are counted by the simulated "
        "object store. All numbers come from docs/results.json.",
        size=12.5,
        fill=m,
    )
    s.legend(24, top + 5 * rh + 58, ["deltalog", "stats", "snapcache", "cache", "duckdb", "deltars"])
    return s


def main() -> None:
    res = load_results()
    for name, fn in [("architecture", architecture), ("log-replay", log_replay), ("strategy-ladder", ladder)]:
        for theme, suffix in [("light", ""), ("dark", "-dark")]:
            path = OUT / f"{name}{suffix}.svg"
            path.write_text(fn(THEMES[theme], res).render(), encoding="utf-8", newline="\n")
            print(f"wrote {path.relative_to(OUT.parent.parent).as_posix()}")


if __name__ == "__main__":
    main()
