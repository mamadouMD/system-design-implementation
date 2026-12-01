"""Consistent Hashing Ring with Virtual Nodes.

Chapter 6 — Data Partitioning & Data Replication:
- Maps both servers (via virtual nodes) and keys onto a 32-bit hash ring [0, 2^32 - 1].
- Virtual nodes reduce key distribution skew and minimize data movement when nodes join/leave.
- To replicate a key across N servers, walk clockwise from hash(key) and pick the first N
  *unique physical nodes* (skipping virtual nodes belonging to an already-selected server).
"""

from __future__ import annotations

import bisect
import hashlib
from dataclasses import dataclass
from typing import Dict, List, Set

RING_SPACE = 2**32


def hash_ring_position(key: str) -> int:
    """Deterministically hash a string onto the 32-bit hash ring [0, 2^32 - 1]."""
    digest = hashlib.sha1(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], byteorder="big")


@dataclass(frozen=True)
class VirtualNode:
    """Represents a single virtual node position on the consistent hash ring."""

    position: int
    node_id: str
    vnode_index: int

    @property
    def label(self) -> str:
        return f"{self.node_id}#v{self.vnode_index}"

    @property
    def angle_deg(self) -> float:
        """Angle in degrees [0, 360) for circular ring visualization."""
        return (self.position / RING_SPACE) * 360.0

    def to_dict(self) -> dict:
        return {
            "position": self.position,
            "node_id": self.node_id,
            "vnode_index": self.vnode_index,
            "label": self.label,
            "angle_deg": round(self.angle_deg, 2),
        }


class ConsistentHashRing:
    """Consistent hash ring supporting virtual nodes and N-replica preference lists."""

    def __init__(self, virtual_nodes_per_server: int = 3) -> None:
        if virtual_nodes_per_server < 1:
            raise ValueError("virtual_nodes_per_server must be >= 1")
        self.virtual_nodes_per_server = virtual_nodes_per_server
        self._positions: List[int] = []
        self._vnodes_by_pos: Dict[int, VirtualNode] = {}
        self._physical_nodes: Set[str] = set()

    @property
    def physical_nodes(self) -> List[str]:
        return sorted(self._physical_nodes)

    @property
    def virtual_nodes(self) -> List[VirtualNode]:
        return [self._vnodes_by_pos[pos] for pos in self._positions]

    def add_node(self, node_id: str) -> List[VirtualNode]:
        """Add a physical node and its virtual nodes onto the ring."""
        if node_id in self._physical_nodes:
            return [v for v in self.virtual_nodes if v.node_id == node_id]

        self._physical_nodes.add(node_id)
        added: List[VirtualNode] = []
        for idx in range(self.virtual_nodes_per_server):
            # Handle extremely rare hash collisions by salting deterministically
            salt = 0
            while True:
                token = f"{node_id}#v{idx}" if salt == 0 else f"{node_id}#v{idx}#{salt}"
                pos = hash_ring_position(token)
                if pos not in self._vnodes_by_pos:
                    break
                salt += 1

            vnode = VirtualNode(position=pos, node_id=node_id, vnode_index=idx)
            bisect.insort(self._positions, pos)
            self._vnodes_by_pos[pos] = vnode
            added.append(vnode)
        return added

    def remove_node(self, node_id: str) -> None:
        """Remove a physical node and all of its virtual nodes from the ring."""
        if node_id not in self._physical_nodes:
            return
        self._physical_nodes.remove(node_id)
        remaining_positions: List[int] = []
        for pos in self._positions:
            if self._vnodes_by_pos[pos].node_id == node_id:
                del self._vnodes_by_pos[pos]
            else:
                remaining_positions.append(pos)
        self._positions = remaining_positions

    def get_key_position(self, key: str) -> int:
        return hash_ring_position(key)

    def get_preference_list(self, key: str, count: int) -> List[str]:
        """Return up to `count` unique physical nodes walking clockwise from hash(key).

        Because virtual nodes of the same physical server may sit adjacent on the ring,
        we explicitly skip duplicate physical servers to guarantee N distinct replicas.
        """
        if not self._positions or count <= 0:
            return []

        key_pos = hash_ring_position(key)
        start_idx = bisect.bisect_left(self._positions, key_pos)
        total_vnodes = len(self._positions)
        target = min(count, len(self._physical_nodes))

        selected: List[str] = []
        seen: Set[str] = set()
        for step in range(total_vnodes):
            idx = (start_idx + step) % total_vnodes
            node_id = self._vnodes_by_pos[self._positions[idx]].node_id
            if node_id not in seen:
                seen.add(node_id)
                selected.append(node_id)
                if len(selected) == target:
                    break
        return selected

    def get_all_nodes_clockwise(self, key: str) -> List[str]:
        """Return all physical nodes in clockwise preference order from hash(key)."""
        return self.get_preference_list(key, len(self._physical_nodes))

    def get_ring_state(self) -> dict:
        return {
            "ring_space": RING_SPACE,
            "virtual_nodes_per_server": self.virtual_nodes_per_server,
            "physical_nodes": self.physical_nodes,
            "virtual_nodes": [v.to_dict() for v in self.virtual_nodes],
        }
