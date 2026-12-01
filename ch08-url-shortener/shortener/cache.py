"""Thread-safe LRU Cache for High-Read URL Redirect Lookups.

Chapter 8 — URL Redirecting Flow:
- URL shorteners are heavily read-dominant (typically 10:1 read-to-write ratio).
- Caching `<short_key -> URL mapping>` in memory avoids hitting the database on hot links.
- Uses Least Recently Used (LRU) eviction when memory capacity is reached.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional


class LRUCache:
    """In-memory LRU Cache with telemetry (hits, misses, evictions, MRU->LRU state)."""

    def __init__(self, capacity: int = 8) -> None:
        self.capacity = max(1, capacity)
        self._store: OrderedDict[str, dict] = OrderedDict()
        self._lock = threading.RLock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.eviction_log: List[dict] = []

    def get(self, key: str) -> Optional[Any]:
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                self.misses += 1
                return None
            # Check optional expiration
            expires_at = entry.get("expires_at")
            if expires_at is not None and time.time() > expires_at:
                del self._store[key]
                self.misses += 1
                return None
            self._store.move_to_end(key, last=False)  # Move to MRU (front)
            entry["hits"] += 1
            entry["last_accessed"] = round(time.time(), 3)
            self.hits += 1
            return entry["value"]

    def put(self, key: str, value: Any, expires_at: Optional[float] = None) -> Optional[str]:
        """Insert or refresh key at MRU position. Returns evicted key if an eviction occurred."""
        with self._lock:
            evicted_key: Optional[str] = None
            if key in self._store:
                self._store.move_to_end(key, last=False)
                self._store[key]["value"] = value
                self._store[key]["expires_at"] = expires_at
                self._store[key]["last_accessed"] = round(time.time(), 3)
                return None

            if len(self._store) >= self.capacity:
                evicted_key, _ = self._store.popitem(last=True)  # Pop LRU (back)
                self.evictions += 1
                self.eviction_log.append(
                    {
                        "evicted_key": evicted_key,
                        "replaced_by": key,
                        "timestamp": round(time.time(), 3),
                    }
                )
                if len(self.eviction_log) > 20:
                    self.eviction_log = self.eviction_log[-20:]

            self._store[key] = {
                "key": key,
                "value": value,
                "hits": 0,
                "expires_at": expires_at,
                "last_accessed": round(time.time(), 3),
            }
            self._store.move_to_end(key, last=False)
            return evicted_key

    def delete(self, key: str) -> None:
        with self._lock:
            self._store.pop(key, None)

    def set_capacity(self, new_capacity: int) -> List[str]:
        with self._lock:
            self.capacity = max(1, int(new_capacity))
            evicted: List[str] = []
            while len(self._store) > self.capacity:
                k, _ = self._store.popitem(last=True)
                self.evictions += 1
                evicted.append(k)
            return evicted

    def clear(self) -> None:
        with self._lock:
            self._store.clear()

    def reset_stats(self) -> None:
        with self._lock:
            self._store.clear()
            self.hits = 0
            self.misses = 0
            self.evictions = 0
            self.eviction_log.clear()

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return round((self.hits / total) * 100.0, 1) if total > 0 else 0.0

    def to_dict(self) -> dict:
        with self._lock:
            items = [
                {
                    "short_url": k,
                    "long_url": v["value"]["long_url"],
                    "redirect_code": v["value"]["redirect_code"],
                    "cache_hits": v["hits"],
                    "position": idx + 1,
                }
                for idx, (k, v) in enumerate(self._store.items())
            ]
            return {
                "capacity": self.capacity,
                "size": len(self._store),
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "hit_rate_pct": self.hit_rate,
                "items_mru_to_lru": items,
                "recent_evictions": list(reversed(self.eviction_log[-6:])),
            }
