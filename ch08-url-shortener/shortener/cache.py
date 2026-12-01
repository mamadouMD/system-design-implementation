"""Cache Layer for High-Read URL Redirect Lookups (In-Memory LRU + Optional Redis).

Chapter 8 — URL Redirecting Flow:
- URL shorteners are heavily read-dominant (typically 10:1 read-to-write ratio).
- Caching `<short_key -> URL mapping>` avoids hitting the database on hot links.
- Uses real Redis when REDIS_URL=redis://... is configured (e.g., via Docker Compose),
  or a thread-safe in-memory LRU Cache with zero external dependencies by default.
"""

from __future__ import annotations

import json
import threading
import time
from collections import OrderedDict
from typing import Any, List, Optional


class LRUCache:
    """In-memory LRU Cache with telemetry (hits, misses, evictions, MRU->LRU state)."""

    backend_name = "InMemory-LRU"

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
                "backend": self.backend_name,
                "capacity": self.capacity,
                "size": len(self._store),
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "hit_rate_pct": self.hit_rate,
                "items_mru_to_lru": items,
                "recent_evictions": list(reversed(self.eviction_log[-6:])),
            }


class RedisURLCache:
    """Redis-backed URL cache (activated via REDIS_URL in Docker Compose)."""

    backend_name = "Redis"
    PREFIX = "urlshort:"

    def __init__(self, redis_url: str, capacity: int = 8) -> None:
        try:
            import redis
        except ImportError as exc:
            raise RuntimeError(
                "Redis support requires `pip install redis` or Docker Compose."
            ) from exc

        self.redis_url = redis_url
        self.capacity = max(1, capacity)
        self._client = redis.Redis.from_url(redis_url, decode_responses=True)
        self._lock = threading.RLock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.eviction_log: List[dict] = []
        self._order: List[str] = []  # Tracks recent keys for UI MRU->LRU display

    def _k(self, key: str) -> str:
        return f"{self.PREFIX}{key}"

    def get(self, key: str) -> Optional[Any]:
        with self._lock:
            raw = self._client.get(self._k(key))
            if raw is None:
                self.misses += 1
                return None
            payload = json.loads(raw)
            expires_at = payload.get("expires_at")
            if expires_at is not None and time.time() > expires_at:
                self._client.delete(self._k(key))
                self.misses += 1
                return None
            self.hits += 1
            if key in self._order:
                self._order.remove(key)
            self._order.insert(0, key)
            return payload["value"]

    def put(self, key: str, value: Any, expires_at: Optional[float] = None) -> Optional[str]:
        with self._lock:
            evicted: Optional[str] = None
            if key in self._order:
                self._order.remove(key)
            elif len(self._order) >= self.capacity:
                evicted = self._order.pop()
                self._client.delete(self._k(evicted))
                self.evictions += 1
                self.eviction_log.append(
                    {
                        "evicted_key": evicted,
                        "replaced_by": key,
                        "timestamp": round(time.time(), 3),
                    }
                )
            self._order.insert(0, key)

            ttl = None
            if expires_at is not None:
                ttl = max(1, int(expires_at - time.time()))
            body = json.dumps({"value": value, "expires_at": expires_at})
            if ttl:
                self._client.setex(self._k(key), ttl, body)
            else:
                self._client.set(self._k(key), body)
            return evicted

    def delete(self, key: str) -> None:
        with self._lock:
            self._client.delete(self._k(key))
            if key in self._order:
                self._order.remove(key)

    def set_capacity(self, new_capacity: int) -> List[str]:
        with self._lock:
            self.capacity = max(1, int(new_capacity))
            evicted: List[str] = []
            while len(self._order) > self.capacity:
                k = self._order.pop()
                self._client.delete(self._k(k))
                self.evictions += 1
                evicted.append(k)
            return evicted

    def clear(self) -> None:
        with self._lock:
            keys = list(self._client.scan_iter(match=f"{self.PREFIX}*"))
            if keys:
                self._client.delete(*keys)
            self._order.clear()

    def reset_stats(self) -> None:
        with self._lock:
            self.clear()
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
            items = []
            for idx, k in enumerate(self._order):
                raw = self._client.get(self._k(k))
                if not raw:
                    continue
                val = json.loads(raw)["value"]
                items.append(
                    {
                        "short_url": k,
                        "long_url": val["long_url"],
                        "redirect_code": val["redirect_code"],
                        "cache_hits": 0,
                        "position": idx + 1,
                    }
                )
            return {
                "backend": self.backend_name,
                "capacity": self.capacity,
                "size": len(items),
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "hit_rate_pct": self.hit_rate,
                "items_mru_to_lru": items,
                "recent_evictions": list(reversed(self.eviction_log[-6:])),
            }


def create_cache(redis_url: Optional[str] = None, capacity: int = 8):
    """Create Redis cache if REDIS_URL is configured, else in-memory LRUCache."""
    if redis_url and redis_url.startswith(("redis://", "rediss://")):
        return RedisURLCache(redis_url=redis_url, capacity=capacity)
    return LRUCache(capacity=capacity)
