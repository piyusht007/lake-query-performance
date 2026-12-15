"""A tiny object-store abstraction over local disk with optional injected latency.

Real lakes live on object storage (ADLS, S3, GCS) where every LIST / GET / HEAD is a
network round trip. Local disk hides that cost, so this wrapper lets the benchmark
charge a configurable per-request delay and counts requests and bytes, which is
what actually dominates interactive query latency on object storage.
"""

from __future__ import annotations

import os
import shutil
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class IOStats:
    requests: int = 0
    list_requests: int = 0
    get_requests: int = 0
    head_requests: int = 0
    bytes_read: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record(self, kind: str, nbytes: int = 0) -> None:
        with self._lock:
            self.requests += 1
            self.bytes_read += nbytes
            if kind == "list":
                self.list_requests += 1
            elif kind == "get":
                self.get_requests += 1
            elif kind == "head":
                self.head_requests += 1

    def reset(self) -> None:
        with self._lock:
            self.requests = self.list_requests = self.get_requests = self.head_requests = 0
            self.bytes_read = 0

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "requests": self.requests,
                "list": self.list_requests,
                "get": self.get_requests,
                "head": self.head_requests,
                "bytes": self.bytes_read,
            }


class LocalObjectStore:
    """Object-store-like access to a directory tree.

    Paths are POSIX-style keys relative to ``root``. ``latency_ms`` is added to every
    request to emulate remote storage round trips; it is 0 by default.
    """

    LIST_PAGE_SIZE = 1000

    def __init__(self, root: str | os.PathLike[str], latency_ms: float = 0.0) -> None:
        self.root = Path(root)
        self.latency_s = max(latency_ms, 0.0) / 1000.0
        self.stats = IOStats()

    def _charge(self, kind: str, nbytes: int = 0) -> None:
        if self.latency_s:
            time.sleep(self.latency_s)
        self.stats.record(kind, nbytes)

    def local_path(self, key: str) -> Path:
        return self.root / key

    def list(self, prefix: str) -> list[str]:
        """List object names directly under ``prefix`` (one request per 1000 keys)."""
        directory = self.root / prefix
        names = sorted(os.listdir(directory)) if directory.is_dir() else []
        pages = max(1, -(-len(names) // self.LIST_PAGE_SIZE))
        for _ in range(pages):
            self._charge("list")
        return names

    def exists(self, key: str) -> bool:
        self._charge("head")
        return (self.root / key).exists()

    def get(self, key: str) -> bytes:
        data = (self.root / key).read_bytes()
        self._charge("get", len(data))
        return data


class LocalFileCache:
    """Read-through cache that materialises remote objects on local disk.

    The first access pays the remote GET; later accesses are served from the
    cache directory and cost nothing on the remote side. Data files in a Delta
    table are immutable, so the object key is a safe cache key.
    """

    def __init__(self, store: LocalObjectStore, cache_dir: str | os.PathLike[str]) -> None:
        self.store = store
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.hits = 0
        self.misses = 0
        self._lock = threading.Lock()

    def fetch(self, key: str) -> Path:
        target = self.cache_dir / key
        if target.exists():
            with self._lock:
                self.hits += 1
            return target
        data = self.store.get(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + f".{threading.get_ident()}.tmp")
        tmp.write_bytes(data)
        os.replace(tmp, target)
        with self._lock:
            self.misses += 1
        return target

    def clear(self) -> None:
        shutil.rmtree(self.cache_dir, ignore_errors=True)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.hits = self.misses = 0
