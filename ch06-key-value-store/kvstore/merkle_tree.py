"""Merkle Tree for Anti-Entropy Synchronization (Handling Permanent Failures).

Chapter 6 — Handling Permanent Failures:
- Each replica hashes its key space into fixed buckets (leaves) and builds a binary hash tree
  bottom-up to a single root hash.
- Two replicas synchronize by comparing root hashes first:
  * If root hashes match, both replicas are identical — zero data transferred!
  * Otherwise, recursively compare left/right children, skipping every matching subtree and
    exchanging ONLY the keys belonging to mismatched leaf buckets.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .vector_clock import VersionedValue


def _sha256_short(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]


@dataclass
class MerkleNode:
    """Single node inside a binary Merkle Tree."""

    node_id: str
    level: int
    bucket_start: int
    bucket_end: int
    hash_value: str
    left: Optional["MerkleNode"] = None
    right: Optional["MerkleNode"] = None
    keys: List[str] = field(default_factory=list)

    @property
    def is_leaf(self) -> bool:
        return self.left is None and self.right is None

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "level": self.level,
            "bucket_range": [self.bucket_start, self.bucket_end],
            "hash": self.hash_value,
            "is_leaf": self.is_leaf,
            "keys": list(self.keys),
            "left": self.left.to_dict() if self.left else None,
            "right": self.right.to_dict() if self.right else None,
        }


class MerkleTree:
    """Fixed-bucket binary Merkle tree over a key-value map."""

    def __init__(
        self,
        items: Dict[str, List[VersionedValue]],
        num_buckets: int = 8,
    ) -> None:
        if num_buckets < 2 or (num_buckets & (num_buckets - 1)) != 0:
            raise ValueError("num_buckets must be a power of 2 >= 2")
        self.num_buckets = num_buckets
        self.buckets: List[Dict[str, List[VersionedValue]]] = [
            {} for _ in range(num_buckets)
        ]

        for key, versions in sorted(items.items()):
            bucket_idx = self.bucket_for_key(key, num_buckets)
            self.buckets[bucket_idx][key] = versions

        self.root = self._build()

    @staticmethod
    def bucket_for_key(key: str, num_buckets: int = 8) -> int:
        digest = hashlib.sha1(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % num_buckets

    @staticmethod
    def _hash_bucket(bucket_items: Dict[str, List[VersionedValue]]) -> str:
        if not bucket_items:
            return _sha256_short("EMPTY_BUCKET")
        canonical = []
        for key in sorted(bucket_items.keys()):
            versions_repr = sorted(
                (v.value, v.deleted, v.clock.format_compact())
                for v in bucket_items[key]
            )
            canonical.append((key, versions_repr))
        return _sha256_short(json.dumps(canonical, sort_keys=True))

    def _build(self) -> MerkleNode:
        # Build leaf layer
        leaves: List[MerkleNode] = []
        for idx, bucket_items in enumerate(self.buckets):
            leaves.append(
                MerkleNode(
                    node_id=f"L{idx}",
                    level=0,
                    bucket_start=idx,
                    bucket_end=idx,
                    hash_value=self._hash_bucket(bucket_items),
                    keys=sorted(bucket_items.keys()),
                )
            )

        current_level = leaves
        level = 1
        while len(current_level) > 1:
            next_level: List[MerkleNode] = []
            for i in range(0, len(current_level), 2):
                left = current_level[i]
                right = current_level[i + 1]
                combined_hash = _sha256_short(f"{left.hash_value}:{right.hash_value}")
                parent_id = (
                    "ROOT"
                    if len(current_level) == 2
                    else f"N{level}_{i // 2}"
                )
                next_level.append(
                    MerkleNode(
                        node_id=parent_id,
                        level=level,
                        bucket_start=left.bucket_start,
                        bucket_end=right.bucket_end,
                        hash_value=combined_hash,
                        left=left,
                        right=right,
                    )
                )
            current_level = next_level
            level += 1

        return current_level[0]

    @property
    def root_hash(self) -> str:
        return self.root.hash_value

    def diff(self, other: "MerkleTree") -> dict:
        """Compare self with other MerkleTree, returning mismatched buckets & traversal trace."""
        if self.num_buckets != other.num_buckets:
            raise ValueError("Cannot diff Merkle trees with different bucket counts")

        mismatched_buckets: List[int] = []
        mismatched_keys: Set[str] = set()
        comparisons: List[dict] = []
        skipped_subtrees: List[str] = []

        def _walk(a: MerkleNode, b: MerkleNode) -> None:
            matched = a.hash_value == b.hash_value
            comparisons.append(
                {
                    "node_id": a.node_id,
                    "bucket_range": [a.bucket_start, a.bucket_end],
                    "hash_a": a.hash_value,
                    "hash_b": b.hash_value,
                    "matched": matched,
                    "is_leaf": a.is_leaf,
                }
            )
            if matched:
                if not a.is_leaf:
                    skipped_subtrees.append(a.node_id)
                return

            if a.is_leaf:
                mismatched_buckets.append(a.bucket_start)
                mismatched_keys.update(a.keys)
                mismatched_keys.update(b.keys)
                return

            assert a.left and b.left and a.right and b.right
            _walk(a.left, b.left)
            _walk(a.right, b.right)

        _walk(self.root, other.root)

        return {
            "in_sync": len(mismatched_buckets) == 0,
            "root_hash_a": self.root_hash,
            "root_hash_b": other.root_hash,
            "mismatched_buckets": mismatched_buckets,
            "mismatched_keys": sorted(mismatched_keys),
            "nodes_compared": len(comparisons),
            "skipped_subtrees": skipped_subtrees,
            "comparisons": comparisons,
        }

    def to_dict(self) -> dict:
        return {
            "num_buckets": self.num_buckets,
            "root_hash": self.root_hash,
            "tree": self.root.to_dict(),
        }
