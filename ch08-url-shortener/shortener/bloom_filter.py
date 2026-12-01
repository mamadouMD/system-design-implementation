"""Bloom Filter for Fast Short-URL Collision Pre-Checks.

Chapter 8 — Hash + Collision Resolution Optimization:
- Querying the database on every candidate hash during collision resolution can be expensive.
- A Bloom Filter acts as an in-memory probabilistic set of existing short keys:
  * If `might_contain(key)` is False -> key is DEFINITELY unused (0 DB lookup needed!).
  * If `might_contain(key)` is True  -> key MAY exist; verify against SQLite DB.
"""

from __future__ import annotations

import hashlib
from typing import List


class BloomFilter:
    """Bit-array Bloom Filter using double hashing."""

    def __init__(self, size: int = 128, num_hashes: int = 3) -> None:
        self.size = max(16, size)
        self.num_hashes = max(1, num_hashes)
        self._bits: List[int] = [0] * self.size
        self._count = 0

    def _positions(self, key: str) -> List[int]:
        raw = key.encode("utf-8")
        h1 = int.from_bytes(hashlib.sha256(raw).digest()[:8], "big")
        h2 = int.from_bytes(hashlib.md5(raw).digest()[:8], "big") or 1
        return [(h1 + i * h2) % self.size for i in range(self.num_hashes)]

    def add(self, key: str) -> List[int]:
        positions = self._positions(key)
        for pos in positions:
            self._bits[pos] = 1
        self._count += 1
        return positions

    def might_contain(self, key: str) -> bool:
        return all(self._bits[pos] == 1 for pos in self._positions(key))

    def probe(self, key: str) -> dict:
        positions = self._positions(key)
        present = all(self._bits[pos] == 1 for pos in positions)
        return {
            "key": key,
            "positions": positions,
            "might_contain": present,
        }

    def clear(self) -> None:
        self._bits = [0] * self.size
        self._count = 0

    def to_dict(self) -> dict:
        ones = sum(self._bits)
        return {
            "size": self.size,
            "num_hashes": self.num_hashes,
            "item_count": self._count,
            "bits_set": ones,
            "fill_ratio": round(ones / self.size, 3),
            "bits": list(self._bits),
        }
