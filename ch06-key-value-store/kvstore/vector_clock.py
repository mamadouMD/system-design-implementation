"""Vector Clocks & Versioned Values for Conflict Detection.

Chapter 6 — Data Versioning & Inconsistency Resolution:
- A vector clock is a map of [server_id -> logical counter], e.g. {S1: 2, S2: 1}.
- Comparing two vector clocks X and Y determines causal ordering:
  * EQUAL:      X[i] == Y[i] for all servers i
  * ANCESTOR:   X[i] <= Y[i] for all i (and strictly < for at least one) -> X is stale
  * DESCENDANT: X[i] >= Y[i] for all i (and strictly > for at least one) -> X supersedes Y
  * CONCURRENT: X[a] > Y[a] and X[b] < Y[b] for some a, b -> CONFLICT!
                Both versions (siblings) must be preserved and resolved by the client.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional


class VectorClock:
    """Immutable vector clock mapping server IDs to logical version counters."""

    def __init__(self, entries: Optional[Dict[str, int]] = None) -> None:
        self._entries: Dict[str, int] = {
            k: int(v) for k, v in (entries or {}).items() if int(v) > 0
        }

    @property
    def entries(self) -> Dict[str, int]:
        return dict(sorted(self._entries.items()))

    def get(self, node_id: str) -> int:
        return self._entries.get(node_id, 0)

    def increment(self, node_id: str) -> "VectorClock":
        """Return a new VectorClock with node_id's counter incremented by 1."""
        updated = dict(self._entries)
        updated[node_id] = updated.get(node_id, 0) + 1
        return VectorClock(updated)

    def compare(self, other: "VectorClock") -> str:
        """Compare causality between self and other.

        Returns one of: 'EQUAL', 'ANCESTOR', 'DESCENDANT', 'CONCURRENT'.
        """
        all_nodes = set(self._entries.keys()) | set(other._entries.keys())
        self_lt_other = False
        self_gt_other = False

        for node in all_nodes:
            a = self._entries.get(node, 0)
            b = other._entries.get(node, 0)
            if a < b:
                self_lt_other = True
            elif a > b:
                self_gt_other = True

        if not self_lt_other and not self_gt_other:
            return "EQUAL"
        if self_lt_other and not self_gt_other:
            return "ANCESTOR"
        if self_gt_other and not self_lt_other:
            return "DESCENDANT"
        return "CONCURRENT"

    @classmethod
    def merge(cls, clocks: Iterable["VectorClock"]) -> "VectorClock":
        """Compute the element-wise maximum across multiple vector clocks."""
        merged: Dict[str, int] = {}
        for clock in clocks:
            for node, count in clock._entries.items():
                if count > merged.get(node, 0):
                    merged[node] = count
        return cls(merged)

    def to_dict(self) -> Dict[str, int]:
        return self.entries

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, int]]) -> "VectorClock":
        return cls(data or {})

    def format_compact(self) -> str:
        if not self._entries:
            return "[]"
        parts = [f"{node}:{cnt}" for node, cnt in sorted(self._entries.items())]
        return "[" + ", ".join(parts) + "]"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VectorClock):
            return False
        return self._entries == other._entries

    def __repr__(self) -> str:
        return f"VectorClock({self.format_compact()})"


@dataclass(frozen=True)
class VersionedValue:
    """A value annotated with its VectorClock and write metadata."""

    value: Optional[str]
    clock: VectorClock
    timestamp: float = field(default_factory=lambda: round(time.time(), 4))
    deleted: bool = False

    def to_dict(self) -> dict:
        return {
            "value": self.value,
            "clock": self.clock.to_dict(),
            "clock_str": self.clock.format_compact(),
            "timestamp": self.timestamp,
            "deleted": self.deleted,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "VersionedValue":
        return cls(
            value=data.get("value"),
            clock=VectorClock.from_dict(data.get("clock")),
            timestamp=float(data.get("timestamp", 0.0)),
            deleted=bool(data.get("deleted", False)),
        )


def reconcile_versions(versions: Iterable[VersionedValue]) -> List[VersionedValue]:
    """Keep only non-dominated (maximal) versions using VectorClock causality.

    - Any version that is an ANCESTOR of another version is discarded as stale.
    - Duplicate versions with EQUAL clocks are deduplicated.
    - CONCURRENT versions are all kept as siblings for client-side conflict resolution.
    """
    unique: List[VersionedValue] = []
    for candidate in versions:
        dominated = False
        survivors: List[VersionedValue] = []

        for existing in unique:
            relation = candidate.clock.compare(existing.clock)
            if relation == "ANCESTOR":
                dominated = True
                survivors.append(existing)
            elif relation == "EQUAL":
                # Keep deterministic entry if identical clock arrives from multiple replicas
                if existing.value == candidate.value and existing.deleted == candidate.deleted:
                    dominated = True
                    survivors.append(existing)
                else:
                    # Same clock but different payload (rare edge case) -> keep newer timestamp
                    if candidate.timestamp >= existing.timestamp:
                        continue
                    dominated = True
                    survivors.append(existing)
            elif relation == "DESCENDANT":
                # Candidate supersedes existing; drop existing
                continue
            else:
                # CONCURRENT -> keep both as siblings
                survivors.append(existing)

        if not dominated:
            survivors.append(candidate)
        unique = survivors

    unique.sort(key=lambda v: (v.clock.format_compact(), v.value or ""))
    return unique
