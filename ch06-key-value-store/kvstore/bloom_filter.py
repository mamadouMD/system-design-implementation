"""Bloom Filter for Fast SSTable Key Existence Checks.

Chapter 6 — Read Path Optimization:
- Before reading an immutable SSTable from disk, the storage engine queries its Bloom Filter.
- Guarantees ZERO false negatives: if `might_contain(key)` is False, the key is definitely
  not in that SSTable, saving an expensive disk seek.
- May produce occasional false positives depending on bit array size (m) and hash count (k).
"""

from __future__ import annotations

import hashlib
from typing import Iterable, List


class BloomFilter:
    """Compact bit-array Bloom filter using double hashing (Kirsch-Mitzenmacher)."""

    def __init__(self, size: int = 64, num_hashes: int = 3) -> None:
        if size < 8:
            raise ValueError("size must be >= 8")
        if num_hashes < 1:
            raise ValueError("num_hashes must be >= 1")
        self.size = size
        self.num_hashes = num_hashes
        self._bits: List[int] = [0] * size
        self._item_count = 0

    def _hashes(self, key: str) -> List[int]:
        raw = key.encode("utf-8")
        h1 = int.from_bytes(hashlib.sha256(raw).digest()[:8], "big")
        h2 = int.from_bytes(hashlib.md5(raw).digest()[:8], "big") or 1
        return [(h1 + i * h2) % self.size for i in range(self.num_hashes)]

    def add(self, key: str) -> List[int]:
        positions = self._hashes(key)
        for pos in positions:
            self._bits[pos] = 1
        self._item_count += 1
        return positions

    def might_contain(self, key: str) -> bool:
        return all(self._bits[pos] == 1 for pos in self._hashes(key))

    def bit_positions(self, key: str) -> List[int]:
        """Expose probed bit indices for educational visualization."""
        return self._hashes(key)

    @property
    def bits(self) -> List[int]:
        return list(self._bits)

    @property
    def fill_ratio(self) -> float:
        return sum(self._bits) / self.size

    def to_dict(self) -> dict:
        return {
            "size": self.size,
            "num_hashes": self.num_hashes,
            "item_count": self._item_count,
            "fill_ratio": round(self.fill_ratio, 3),
            "bits": self.bits,
        }

    @classmethod
    def from_keys(
        cls, keys: Iterable[str], size: int = 64, num_hashes: int = 3
    ) -> "BloomFilter":
        bf = cls(size=size, num_hashes=num_hashes)
        for key in keys:
            bf.add(key)
        return bf
