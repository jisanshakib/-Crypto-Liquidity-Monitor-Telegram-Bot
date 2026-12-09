"""Lightweight bounded LRU + TTL cache for RPC metadata, prices, and DB snapshots."""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Generic, Optional, TypeVar

K = TypeVar("K")
V = TypeVar("V")


@dataclass
class _Entry(Generic[V]):
    value: V
    expires_at: float


class TTLCache(Generic[K, V]):
    """In-memory bounded LRU cache with monotonic TTL expiration.

    Safe for single-threaded asyncio loops and prevents unbounded memory growth
    during 24/7 operation on Railway.
    """

    def __init__(self, *, max_size: int = 1024, ttl_seconds: float = 300.0) -> None:
        self._max_size = max(1, int(max_size))
        self._ttl = max(0.0, float(ttl_seconds))
        self._store: OrderedDict[K, _Entry[V]] = OrderedDict()

    def get(self, key: K) -> Optional[V]:
        entry = self._store.get(key)
        if entry is None:
            return None
        if time.monotonic() >= entry.expires_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return entry.value

    def set(self, key: K, value: V, *, ttl_seconds: Optional[float] = None) -> V:
        ttl = self._ttl if ttl_seconds is None else max(0.0, float(ttl_seconds))
        self._store[key] = _Entry(value=value, expires_at=time.monotonic() + ttl)
        self._store.move_to_end(key)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)
        return value

    def invalidate(self, key: K) -> None:
        self._store.pop(key, None)

    def clear(self) -> None:
        self._store.clear()

    def __len__(self) -> int:
        return len(self._store)
