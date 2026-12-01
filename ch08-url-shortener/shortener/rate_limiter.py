"""Token Bucket Rate Limiter (Chapter 8 Wrap-Up: Preventing Abuse).

Protects the `POST /api/v1/data/shorten` endpoint from malicious clients flooding
the system with shorten requests.
"""

from __future__ import annotations

import threading
import time
from typing import Dict


class TokenBucketRateLimiter:
    """Per-client Token Bucket rate limiter."""

    def __init__(self, capacity: int = 5, refill_rate_per_sec: float = 0.5) -> None:
        self.capacity = max(1, capacity)
        self.refill_rate = max(0.05, float(refill_rate_per_sec))
        self._lock = threading.RLock()
        self._buckets: Dict[str, dict] = {}
        self.allowed_count = 0
        self.blocked_count = 0

    def _refill(self, bucket: dict, now: float) -> None:
        elapsed = max(0.0, now - bucket["last_refill"])
        bucket["tokens"] = min(
            float(self.capacity), bucket["tokens"] + elapsed * self.refill_rate
        )
        bucket["last_refill"] = now

    def allow(self, client_id: str) -> dict:
        """Consume 1 token for `client_id` if available; otherwise reject (HTTP 429)."""
        with self._lock:
            now = time.time()
            bucket = self._buckets.get(client_id)
            if bucket is None:
                bucket = {
                    "tokens": float(self.capacity),
                    "last_refill": now,
                    "allowed": 0,
                    "blocked": 0,
                }
                self._buckets[client_id] = bucket
            else:
                self._refill(bucket, now)

            if bucket["tokens"] >= 1.0:
                bucket["tokens"] -= 1.0
                bucket["allowed"] += 1
                self.allowed_count += 1
                return {
                    "allowed": True,
                    "client_id": client_id,
                    "tokens_remaining": round(bucket["tokens"], 2),
                    "capacity": self.capacity,
                    "retry_after_sec": 0.0,
                }

            bucket["blocked"] += 1
            self.blocked_count += 1
            needed = 1.0 - bucket["tokens"]
            retry_after = round(needed / self.refill_rate, 2)
            return {
                "allowed": False,
                "client_id": client_id,
                "tokens_remaining": round(bucket["tokens"], 2),
                "capacity": self.capacity,
                "retry_after_sec": retry_after,
            }

    def configure(
        self, capacity: int | None = None, refill_rate_per_sec: float | None = None
    ) -> None:
        with self._lock:
            if capacity is not None:
                self.capacity = max(1, int(capacity))
                for b in self._buckets.values():
                    b["tokens"] = min(b["tokens"], float(self.capacity))
            if refill_rate_per_sec is not None:
                self.refill_rate = max(0.05, float(refill_rate_per_sec))

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()
            self.allowed_count = 0
            self.blocked_count = 0

    def to_dict(self) -> dict:
        with self._lock:
            now = time.time()
            clients = []
            for cid, b in sorted(self._buckets.items()):
                self._refill(b, now)
                clients.append(
                    {
                        "client_id": cid,
                        "tokens": round(b["tokens"], 2),
                        "capacity": self.capacity,
                        "allowed": b["allowed"],
                        "blocked": b["blocked"],
                    }
                )
            return {
                "capacity": self.capacity,
                "refill_rate_per_sec": self.refill_rate,
                "total_allowed": self.allowed_count,
                "total_blocked": self.blocked_count,
                "clients": clients,
            }
