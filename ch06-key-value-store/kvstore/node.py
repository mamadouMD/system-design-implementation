"""Storage Node combining LSM-Tree StorageEngine, Gossip Member, and Hinted Handoff.

Represents a single server (e.g., S0, S1, S2...) in the distributed key-value ring.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .merkle_tree import MerkleTree
from .storage_engine import StorageEngine
from .vector_clock import VersionedValue


@dataclass
class HintedWrite:
    """A write held temporarily on a healthy node on behalf of an unreachable target node."""

    target_node_id: str
    key: str
    version: VersionedValue

    def to_dict(self) -> dict:
        return {
            "target_node_id": self.target_node_id,
            "key": self.key,
            "version": self.version.to_dict(),
        }


class StorageNode:
    """Single node in the distributed key-value store cluster."""

    def __init__(
        self,
        node_id: str,
        data_dir: Optional[Path] = None,
        memtable_threshold: int = 4,
    ) -> None:
        self.node_id = node_id
        self.is_up: bool = True
        self.partition_group: str = "A"
        self.storage = StorageEngine(
            node_id=node_id,
            data_dir=data_dir,
            memtable_threshold=memtable_threshold,
        )
        # target_node_id -> pending HintedWrites queued for handoff
        self.hints: Dict[str, List[HintedWrite]] = {}

    def local_put(self, key: str, version: VersionedValue) -> dict:
        if not self.is_up:
            raise RuntimeError(f"Node {self.node_id} is DOWN")
        return self.storage.put(key, version)

    def local_get(self, key: str) -> Tuple[List[VersionedValue], dict]:
        if not self.is_up:
            raise RuntimeError(f"Node {self.node_id} is DOWN")
        return self.storage.get_with_trace(key)

    def store_hint(self, target_node_id: str, key: str, version: VersionedValue) -> None:
        if not self.is_up:
            raise RuntimeError(f"Node {self.node_id} is DOWN")
        self.hints.setdefault(target_node_id, []).append(
            HintedWrite(target_node_id=target_node_id, key=key, version=version)
        )

    def pop_hints_for(self, target_node_id: str) -> List[HintedWrite]:
        return self.hints.pop(target_node_id, [])

    def build_merkle_tree(self, num_buckets: int = 8) -> MerkleTree:
        return MerkleTree(self.storage.all_items(), num_buckets=num_buckets)

    def total_hints_count(self) -> int:
        return sum(len(items) for items in self.hints.values())

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "is_up": self.is_up,
            "partition_group": self.partition_group,
            "hints_count": self.total_hints_count(),
            "hints": {
                target: [h.to_dict() for h in items]
                for target, items in sorted(self.hints.items())
            },
            "storage": self.storage.to_dict(),
        }
