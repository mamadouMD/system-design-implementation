"""Distributed Key-Value Store Cluster & Coordinator.

Brings together every Chapter 6 building block from Alex Xu's *System Design Interview*:
- Consistent Hashing with virtual nodes (data partitioning & N-replica placement)
- Tunable Quorum Consensus (N, W, R) & CAP trade-offs
- Versioning & Conflict Detection via Vector Clocks (+ Read Repair)
- Decentralized Failure Detection via Gossip Protocol
- Temporary Failure Handling via Sloppy Quorum & Hinted Handoff
- Permanent Failure Recovery via Merkle Tree Anti-Entropy
- Per-node LSM-Tree Storage Engine (WAL -> MemTable -> SSTables + Bloom Filter)
"""

from __future__ import annotations

import random
import shutil
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .consistent_hashing import RING_SPACE, ConsistentHashRing
from .gossip import GossipMember, run_gossip_round
from .merkle_tree import MerkleTree
from .node import StorageNode
from .vector_clock import VectorClock, VersionedValue, reconcile_versions


class DistributedKVCluster:
    """Simulated multi-node Dynamo/Cassandra-style distributed key-value cluster."""

    def __init__(
        self,
        node_ids: Optional[List[str]] = None,
        n: int = 3,
        w: int = 2,
        r: int = 2,
        virtual_nodes: int = 3,
        sloppy_quorum: bool = True,
        memtable_threshold: int = 4,
        data_root: Optional[Path] = None,
        seed: int = 42,
    ) -> None:
        self.data_root = Path(data_root) if data_root else None
        self.virtual_nodes = virtual_nodes
        self.memtable_threshold = memtable_threshold
        self.sloppy_quorum = sloppy_quorum
        self._rng = random.Random(seed)

        self.ring = ConsistentHashRing(virtual_nodes_per_server=virtual_nodes)
        self.nodes: Dict[str, StorageNode] = {}
        self.gossip: Dict[str, GossipMember] = {}
        self.gossip_tick_count: int = 0
        self.partition_active: bool = False
        self.event_log: List[dict] = []
        self.last_operation: Optional[dict] = None
        self._event_seq: int = 0

        initial_nodes = node_ids or [f"S{i}" for i in range(6)]
        for nid in initial_nodes:
            self._create_node(nid)

        self.n = min(n, len(self.nodes))
        self.w = min(w, self.n)
        self.r = min(r, self.n)

    def _create_node(self, node_id: str) -> StorageNode:
        node_dir = (self.data_root / node_id) if self.data_root else None
        node = StorageNode(
            node_id=node_id,
            data_dir=node_dir,
            memtable_threshold=self.memtable_threshold,
        )
        self.nodes[node_id] = node
        self.ring.add_node(node_id)

        all_ids = list(self.nodes.keys())
        self.gossip[node_id] = GossipMember(node_id=node_id, peers=all_ids)
        for peer_id, member in self.gossip.items():
            if peer_id != node_id:
                member.add_peer(node_id, current_tick=self.gossip_tick_count)
        return node

    def _record_event(self, kind: str, summary: str, details: dict) -> dict:
        self._event_seq += 1
        event = {
            "id": self._event_seq,
            "kind": kind,
            "summary": summary,
            "timestamp": round(time.time(), 3),
            "details": details,
        }
        self.event_log.append(event)
        if len(self.event_log) > 80:
            self.event_log = self.event_log[-80:]
        return event

    # ------------------------------------------------------------------
    # Configuration & Topology Management
    # ------------------------------------------------------------------
    def configure(
        self,
        n: Optional[int] = None,
        w: Optional[int] = None,
        r: Optional[int] = None,
        sloppy_quorum: Optional[bool] = None,
        memtable_threshold: Optional[int] = None,
    ) -> dict:
        max_n = max(1, len(self.nodes))
        if n is not None:
            self.n = max(1, min(int(n), max_n))
        if w is not None:
            self.w = max(1, min(int(w), self.n))
        else:
            self.w = min(self.w, self.n)
        if r is not None:
            self.r = max(1, min(int(r), self.n))
        else:
            self.r = min(self.r, self.n)
        if sloppy_quorum is not None:
            self.sloppy_quorum = bool(sloppy_quorum)
        if memtable_threshold is not None:
            self.memtable_threshold = max(1, int(memtable_threshold))
            for node in self.nodes.values():
                node.storage.memtable_threshold = self.memtable_threshold

        cfg = self.get_config()
        self._record_event(
            "CONFIG",
            f"Updated quorum N={self.n}, W={self.w}, R={self.r} ({cfg['consistency_label']})",
            cfg,
        )
        return cfg

    def get_config(self) -> dict:
        strong = (self.w + self.r) > self.n
        if strong and self.w == self.n and self.r == 1:
            mode = "Fast Reads (Strong Consistency)"
        elif strong and self.r == self.n and self.w == 1:
            mode = "Fast Writes (Strong Consistency)"
        elif strong:
            mode = "Strong Consistency (W + R > N)"
        else:
            mode = "Eventual Consistency (W + R <= N)"

        return {
            "n": self.n,
            "w": self.w,
            "r": self.r,
            "strong_consistency": strong,
            "consistency_label": mode,
            "sloppy_quorum": self.sloppy_quorum,
            "memtable_threshold": self.memtable_threshold,
            "virtual_nodes": self.virtual_nodes,
        }

    def add_node(self, node_id: str) -> dict:
        if node_id in self.nodes:
            raise ValueError(f"Node '{node_id}' already exists")
        self._create_node(node_id)
        self._record_event(
            "TOPOLOGY",
            f"Added node {node_id} with {self.virtual_nodes} virtual nodes",
            {"node_id": node_id},
        )
        return self.nodes[node_id].to_dict()

    def remove_node(self, node_id: str) -> dict:
        if node_id not in self.nodes:
            raise ValueError(f"Node '{node_id}' does not exist")
        if len(self.nodes) <= 1:
            raise ValueError("Cannot remove the last remaining node")
        self.ring.remove_node(node_id)
        del self.nodes[node_id]
        self.gossip.pop(node_id, None)
        for member in self.gossip.values():
            member.remove_peer(node_id)
        self.n = min(self.n, len(self.nodes))
        self.w = min(self.w, self.n)
        self.r = min(self.r, self.n)
        self._record_event("TOPOLOGY", f"Removed node {node_id} from ring", {"node_id": node_id})
        return {"removed": node_id}

    # ------------------------------------------------------------------
    # Reachability, Failures, Partitions & Hinted Handoff
    # ------------------------------------------------------------------
    def can_communicate(self, node_a: str, node_b: str) -> bool:
        if node_a not in self.nodes or node_b not in self.nodes:
            return False
        na = self.nodes[node_a]
        nb = self.nodes[node_b]
        if not na.is_up or not nb.is_up:
            return False
        if self.partition_active and na.partition_group != nb.partition_group:
            return False
        return True

    def stop_node(self, node_id: str) -> dict:
        if node_id not in self.nodes:
            raise ValueError(f"Unknown node '{node_id}'")
        self.nodes[node_id].is_up = False
        self._record_event("FAILURE", f"Node {node_id} went DOWN", {"node_id": node_id})
        return {"node_id": node_id, "is_up": False}

    def start_node(self, node_id: str) -> dict:
        if node_id not in self.nodes:
            raise ValueError(f"Unknown node '{node_id}'")
        self.nodes[node_id].is_up = True
        delivered = self._deliver_hints_for(node_id)
        summary = f"Node {node_id} recovered (UP)"
        if delivered:
            summary += f" — received {len(delivered)} hinted handoff(s)"
        self._record_event(
            "RECOVERY",
            summary,
            {"node_id": node_id, "hints_delivered": delivered},
        )
        return {"node_id": node_id, "is_up": True, "hints_delivered": delivered}

    def _deliver_hints_for(self, target_node_id: str) -> List[dict]:
        """Deliver any queued Hinted Handoffs from reachable nodes back to target_node_id."""
        delivered: List[dict] = []
        target = self.nodes[target_node_id]
        if not target.is_up:
            return delivered

        for holder_id, holder in sorted(self.nodes.items()):
            if holder_id == target_node_id or not self.can_communicate(holder_id, target_node_id):
                continue
            pending = holder.pop_hints_for(target_node_id)
            for hint in pending:
                target.local_put(hint.key, hint.version)
                delivered.append(
                    {
                        "from_node": holder_id,
                        "to_node": target_node_id,
                        "key": hint.key,
                        "value": hint.version.value,
                        "clock": hint.version.clock.format_compact(),
                    }
                )
        return delivered

    def set_partition(self, group_a: List[str], group_b: List[str]) -> dict:
        """Split nodes into two mutually unreachable network partitions (A vs B)."""
        unknown = [nid for nid in (*group_a, *group_b) if nid not in self.nodes]
        if unknown:
            raise ValueError(f"Unknown node(s): {unknown}")
        self.partition_active = True
        for nid in self.nodes:
            self.nodes[nid].partition_group = "B" if nid in group_b else "A"
        actual_a = sorted(nid for nid, n in self.nodes.items() if n.partition_group == "A")
        actual_b = sorted(nid for nid, n in self.nodes.items() if n.partition_group == "B")
        self._record_event(
            "PARTITION",
            f"Network partition created: Group A {actual_a} | Group B {actual_b}",
            {"group_a": actual_a, "group_b": actual_b},
        )
        return {"partition_active": True, "group_a": actual_a, "group_b": actual_b}

    def heal_partition(self) -> dict:
        """Restore full network connectivity and flush pending hinted handoffs."""
        self.partition_active = False
        for node in self.nodes.values():
            node.partition_group = "A"
        all_delivered: List[dict] = []
        for nid in sorted(self.nodes.keys()):
            all_delivered.extend(self._deliver_hints_for(nid))
        self._record_event(
            "PARTITION",
            f"Network partition healed ({len(all_delivered)} hint(s) handed off)",
            {"partition_active": False, "hints_delivered": all_delivered},
        )
        return {"partition_active": False, "hints_delivered": all_delivered}

    # ------------------------------------------------------------------
    # Coordinator PUT / GET / Conflict Resolution
    # ------------------------------------------------------------------
    def _pick_coordinator(
        self, preference_list: List[str], preferred: Optional[str]
    ) -> Optional[str]:
        if preferred is not None:
            if preferred not in self.nodes:
                raise ValueError(f"Unknown coordinator '{preferred}'")
            if not self.nodes[preferred].is_up:
                return None
            return preferred
        for nid in preference_list:
            if self.nodes[nid].is_up:
                return nid
        for nid in sorted(self.nodes.keys()):
            if self.nodes[nid].is_up:
                return nid
        return None

    def put(
        self,
        key: str,
        value: str,
        coordinator_id: Optional[str] = None,
        context_clock: Optional[Dict[str, int]] = None,
    ) -> dict:
        """Coordinator-driven quorum write with Vector Clocks and optional Sloppy Quorum."""
        key = key.strip()
        if not key:
            raise ValueError("Key must be non-empty")

        key_pos = self.ring.get_key_position(key)
        all_clockwise = self.ring.get_all_nodes_clockwise(key)
        preference_list = all_clockwise[: self.n]
        coord = self._pick_coordinator(preference_list, coordinator_id)

        if coord is None:
            result = {
                "ok": False,
                "op": "PUT",
                "key": key,
                "value": value,
                "error": f"Coordinator '{coordinator_id or 'any'}' is DOWN",
                "key_position": key_pos,
                "key_angle_deg": round((key_pos / RING_SPACE) * 360.0, 2),
                "preference_list": preference_list,
            }
            self.last_operation = result
            self._record_event("PUT_FAIL", f"PUT {key} failed: no coordinator available", result)
            return result

        # Build causal vector clock
        if context_clock is not None:
            base_clock = VectorClock.from_dict(context_clock)
        else:
            existing_local = self.nodes[coord].storage.all_items().get(key, [])
            if existing_local:
                base_clock = VectorClock.merge(v.clock for v in existing_local)
            else:
                base_clock = VectorClock()

        new_clock = base_clock.increment(coord)
        version = VersionedValue(value=value, clock=new_clock)

        acks: List[str] = []
        failed_primaries: List[str] = []
        hints_written: List[dict] = []
        storage_events: Dict[str, dict] = {}
        used_standins = set(preference_list)

        # Write to primary replicas (or sloppy fallback nodes if enabled)
        for replica_id in preference_list:
            if self.can_communicate(coord, replica_id):
                st_res = self.nodes[replica_id].local_put(key, version)
                acks.append(replica_id)
                storage_events[replica_id] = st_res
            else:
                failed_primaries.append(replica_id)
                if self.sloppy_quorum:
                    # Walk further clockwise to find the first reachable healthy stand-in
                    standin = next(
                        (
                            nid
                            for nid in all_clockwise
                            if nid not in used_standins
                            and self.can_communicate(coord, nid)
                        ),
                        None,
                    )
                    if standin is not None:
                        used_standins.add(standin)
                        self.nodes[standin].store_hint(replica_id, key, version)
                        acks.append(standin)
                        hints_written.append(
                            {
                                "holder": standin,
                                "intended_for": replica_id,
                                "key": key,
                            }
                        )

        quorum_met = len(acks) >= self.w
        result = {
            "ok": quorum_met,
            "op": "PUT",
            "key": key,
            "value": value,
            "version": version.to_dict(),
            "coordinator": coord,
            "key_position": key_pos,
            "key_angle_deg": round((key_pos / RING_SPACE) * 360.0, 2),
            "preference_list": preference_list,
            "acks": acks,
            "ack_count": len(acks),
            "required_w": self.w,
            "failed_primaries": failed_primaries,
            "hints_written": hints_written,
            "sloppy_quorum_used": len(hints_written) > 0,
            "storage_events": storage_events,
            "error": (
                None
                if quorum_met
                else f"Write quorum not met: got {len(acks)} ack(s), need W={self.w}"
            ),
        }
        self.last_operation = result

        if quorum_met:
            hint_note = f" (+{len(hints_written)} hint)" if hints_written else ""
            self._record_event(
                "PUT",
                f"PUT {key}='{value}' via {coord} {new_clock.format_compact()} -> {len(acks)}/{self.w} acks{hint_note}",
                result,
            )
        else:
            self._record_event(
                "PUT_FAIL",
                f"PUT {key} FAILED via {coord}: {len(acks)}/{self.w} acks (down/unreachable: {failed_primaries})",
                result,
            )
        return result

    def get(
        self,
        key: str,
        coordinator_id: Optional[str] = None,
        read_repair: bool = True,
    ) -> dict:
        """Coordinator-driven quorum read with Vector Clock reconciliation & Read Repair."""
        key = key.strip()
        if not key:
            raise ValueError("Key must be non-empty")

        key_pos = self.ring.get_key_position(key)
        all_clockwise = self.ring.get_all_nodes_clockwise(key)
        preference_list = all_clockwise[: self.n]
        coord = self._pick_coordinator(preference_list, coordinator_id)

        if coord is None:
            result = {
                "ok": False,
                "op": "GET",
                "key": key,
                "error": f"Coordinator '{coordinator_id or 'any'}' is DOWN",
                "key_position": key_pos,
                "key_angle_deg": round((key_pos / RING_SPACE) * 360.0, 2),
                "preference_list": preference_list,
            }
            self.last_operation = result
            return result

        responses: Dict[str, List[VersionedValue]] = {}
        read_traces: Dict[str, dict] = {}
        failed_primaries: List[str] = []
        hint_sources: List[str] = []

        for replica_id in preference_list:
            if self.can_communicate(coord, replica_id):
                versions, trace = self.nodes[replica_id].local_get(key)
                responses[replica_id] = versions
                read_traces[replica_id] = trace
            else:
                failed_primaries.append(replica_id)

        # In sloppy quorum mode, if primaries are down, check nodes holding hints for them
        if self.sloppy_quorum and failed_primaries:
            for nid in all_clockwise:
                if nid in responses or not self.can_communicate(coord, nid):
                    continue
                node = self.nodes[nid]
                hint_versions: List[VersionedValue] = []
                for missing_primary in failed_primaries:
                    for hint in node.hints.get(missing_primary, []):
                        if hint.key == key:
                            hint_versions.append(hint.version)
                if hint_versions:
                    responses[nid] = reconcile_versions(hint_versions)
                    hint_sources.append(nid)
                    read_traces[nid] = {
                        "key": key,
                        "source": "hinted_handoff_queue",
                        "memtable_hit": False,
                        "bloom_skips": 0,
                        "disk_reads": 0,
                        "sstables_checked": [],
                    }

        quorum_met = len(responses) >= self.r
        all_versions: List[VersionedValue] = []
        for vs in responses.values():
            all_versions.extend(vs)
        reconciled = reconcile_versions(all_versions)

        conflict = len(reconciled) > 1
        merged_clock = (
            VectorClock.merge(v.clock for v in reconciled).to_dict()
            if reconciled
            else {}
        )

        # Read Repair: when quorum met and a single winning version exists, repair stale primaries
        repaired_nodes: List[str] = []
        if quorum_met and read_repair and len(reconciled) == 1:
            winner = reconciled[0]
            for replica_id in preference_list:
                if replica_id not in responses:
                    continue
                replica_vs = responses[replica_id]
                if not replica_vs or replica_vs != [winner]:
                    self.nodes[replica_id].local_put(key, winner)
                    repaired_nodes.append(replica_id)

        result = {
            "ok": quorum_met,
            "op": "GET",
            "key": key,
            "coordinator": coord,
            "key_position": key_pos,
            "key_angle_deg": round((key_pos / RING_SPACE) * 360.0, 2),
            "preference_list": preference_list,
            "responded_nodes": list(responses.keys()),
            "response_count": len(responses),
            "required_r": self.r,
            "failed_primaries": failed_primaries,
            "hint_sources": hint_sources,
            "found": len(reconciled) > 0,
            "conflict": conflict,
            "versions": [v.to_dict() for v in reconciled],
            "merged_clock": merged_clock,
            "repaired_nodes": repaired_nodes,
            "replica_responses": {
                nid: [v.to_dict() for v in vs] for nid, vs in responses.items()
            },
            "read_traces": read_traces,
            "error": (
                None
                if quorum_met
                else f"Read quorum not met: got {len(responses)} response(s), need R={self.r}"
            ),
        }
        self.last_operation = result

        if not quorum_met:
            self._record_event(
                "GET_FAIL",
                f"GET {key} FAILED via {coord}: {len(responses)}/{self.r} responses",
                result,
            )
        elif conflict:
            vals = [f"'{v.value}' {v.clock.format_compact()}" for v in reconciled]
            self._record_event(
                "CONFLICT",
                f"GET {key} detected {len(reconciled)} concurrent siblings: {', '.join(vals)}",
                result,
            )
        else:
            val_desc = (
                f"'{reconciled[0].value}' {reconciled[0].clock.format_compact()}"
                if reconciled
                else "<NOT FOUND>"
            )
            repair_note = f" (read-repaired {repaired_nodes})" if repaired_nodes else ""
            self._record_event(
                "GET",
                f"GET {key} via {coord} -> {val_desc}{repair_note}",
                result,
            )
        return result

    def resolve_conflict(
        self,
        key: str,
        resolved_value: str,
        merged_clock: Dict[str, int],
        coordinator_id: Optional[str] = None,
    ) -> dict:
        """Client-side conflict resolution: write reconciled value with merged vector clock."""
        res = self.put(
            key=key,
            value=resolved_value,
            coordinator_id=coordinator_id,
            context_clock=merged_clock,
        )
        if res.get("ok"):
            self._record_event(
                "RESOLVE",
                f"Resolved conflict on {key} -> '{resolved_value}' {res['version']['clock_str']}",
                res,
            )
        return res

    # ------------------------------------------------------------------
    # Gossip Protocol & Merkle Tree Anti-Entropy
    # ------------------------------------------------------------------
    def gossip_step(self, rounds: int = 1) -> dict:
        """Advance decentralized gossip protocol by `rounds` ticks."""
        round_results: List[dict] = []
        for _ in range(max(1, rounds)):
            self.gossip_tick_count += 1
            res = run_gossip_round(
                members=self.gossip,
                is_node_up=lambda nid: self.nodes[nid].is_up,
                can_communicate=self.can_communicate,
                current_tick=self.gossip_tick_count,
                fanout=2,
                rng=self._rng,
            )
            round_results.append(res)
            if res["transitions"]:
                notes = ", ".join(
                    f"{t['observer']} marks {t['subject']} {t['to']}"
                    for t in res["transitions"][:4]
                )
                self._record_event(
                    "GOSSIP",
                    f"Gossip tick #{self.gossip_tick_count}: {notes}",
                    res,
                )

        if not any(r["transitions"] for r in round_results):
            self._record_event(
                "GOSSIP",
                f"Gossip advanced to tick #{self.gossip_tick_count} (all heartbeat tables synced)",
                {"tick": self.gossip_tick_count},
            )
        return {
            "tick": self.gossip_tick_count,
            "rounds": round_results,
            "tables": {nid: m.to_dict() for nid, m in sorted(self.gossip.items())},
        }

    def merkle_compare(self, node_a: str, node_b: str, num_buckets: int = 8) -> dict:
        """Build and diff Merkle Trees for two nodes without mutating data."""
        if node_a not in self.nodes or node_b not in self.nodes:
            raise ValueError("Both nodes must exist in the cluster")
        tree_a = self.nodes[node_a].build_merkle_tree(num_buckets=num_buckets)
        tree_b = self.nodes[node_b].build_merkle_tree(num_buckets=num_buckets)
        diff = tree_a.diff(tree_b)
        return {
            "node_a": node_a,
            "node_b": node_b,
            "tree_a": tree_a.to_dict(),
            "tree_b": tree_b.to_dict(),
            "diff": diff,
        }

    def anti_entropy_sync(
        self, node_a: str, node_b: str, num_buckets: int = 8
    ) -> dict:
        """Synchronize two replicas using Merkle Tree diff (only mismatched buckets exchanged)."""
        if node_a not in self.nodes or node_b not in self.nodes:
            raise ValueError("Both nodes must exist in the cluster")
        if not self.can_communicate(node_a, node_b):
            raise RuntimeError(f"Nodes {node_a} and {node_b} cannot currently communicate")

        before = self.merkle_compare(node_a, node_b, num_buckets=num_buckets)
        mismatched_keys = before["diff"]["mismatched_keys"]

        synced_keys: List[dict] = []
        items_a = self.nodes[node_a].storage.all_items()
        items_b = self.nodes[node_b].storage.all_items()

        for key in mismatched_keys:
            combined = reconcile_versions([*items_a.get(key, []), *items_b.get(key, [])])
            for version in combined:
                self.nodes[node_a].local_put(key, version)
                self.nodes[node_b].local_put(key, version)
            synced_keys.append(
                {
                    "key": key,
                    "versions": [v.to_dict() for v in combined],
                }
            )

        after = self.merkle_compare(node_a, node_b, num_buckets=num_buckets)
        result = {
            "node_a": node_a,
            "node_b": node_b,
            "before": before,
            "after": after,
            "synced_keys": synced_keys,
        }
        self._record_event(
            "MERKLE_SYNC",
            f"Anti-entropy sync {node_a} <-> {node_b}: repaired {len(synced_keys)} key(s) in {len(before['diff']['mismatched_buckets'])} bucket(s)",
            {
                "node_a": node_a,
                "node_b": node_b,
                "mismatched_buckets": before["diff"]["mismatched_buckets"],
                "skipped_subtrees": before["diff"]["skipped_subtrees"],
                "synced_keys": [k["key"] for k in synced_keys],
            },
        )
        return result

    # ------------------------------------------------------------------
    # Storage Engine Controls
    # ------------------------------------------------------------------
    def flush_node(self, node_id: str) -> dict:
        if node_id not in self.nodes:
            raise ValueError(f"Unknown node '{node_id}'")
        table = self.nodes[node_id].storage.flush()
        if table is None:
            return {"node_id": node_id, "flushed": False, "message": "MemTable is empty"}
        self._record_event(
            "FLUSH",
            f"Node {node_id} flushed MemTable -> {table.table_id} ({len(table.entries)} keys + Bloom Filter)",
            {"node_id": node_id, "table_id": table.table_id, "keys": table.sorted_keys},
        )
        return {"node_id": node_id, "flushed": True, "table": table.to_dict()}

    def compact_node(self, node_id: str) -> dict:
        if node_id not in self.nodes:
            raise ValueError(f"Unknown node '{node_id}'")
        table = self.nodes[node_id].storage.compact()
        if table is None:
            return {
                "node_id": node_id,
                "compacted": False,
                "message": "Need at least 2 SSTables to compact",
            }
        self._record_event(
            "COMPACT",
            f"Node {node_id} compacted SSTables -> {table.table_id} ({len(table.entries)} unique keys)",
            {"node_id": node_id, "table_id": table.table_id},
        )
        return {"node_id": node_id, "compacted": True, "table": table.to_dict()}

    # ------------------------------------------------------------------
    # Guided Chapter 6 Learning Scenarios
    # ------------------------------------------------------------------
    def reset(self) -> dict:
        """Reset cluster to a clean 6-node state."""
        if self.data_root and self.data_root.exists():
            shutil.rmtree(self.data_root)
        self.__init__(
            node_ids=[f"S{i}" for i in range(6)],
            n=3,
            w=2,
            r=2,
            virtual_nodes=self.virtual_nodes,
            sloppy_quorum=True,
            memtable_threshold=4,
            data_root=self.data_root,
        )
        self._record_event("SYSTEM", "Cluster reset to fresh 6-node state (N=3, W=2, R=2)", {})
        return self.get_state()

    def run_scenario(self, scenario_name: str) -> dict:
        """Execute a curated Chapter 6 scenario so the user can see concepts live."""
        self.reset()

        if scenario_name == "hinted_handoff":
            # Write key, stop one primary replica, write update with sloppy quorum
            key = "session:alpha"
            pref = self.ring.get_preference_list(key, self.n)
            self.put(key, "logged-in-v1")
            down_node = pref[1]
            self.stop_node(down_node)
            write_res = self.put(key, "checkout-v2")
            return {
                "scenario": "hinted_handoff",
                "title": "Temporary Failure: Sloppy Quorum & Hinted Handoff",
                "explanation": (
                    f"Key '{key}' maps to primary replicas {pref}. Node {down_node} went DOWN, "
                    f"so coordinator {write_res['coordinator']} routed a temporary Hinted Handoff "
                    f"to stand-in node {write_res['hints_written'][0]['holder'] if write_res['hints_written'] else 'N/A'} "
                    f"to still meet W={self.w}. Click 'Bring UP' on {down_node} to watch the hint automatically hand off!"
                ),
                "focus_key": key,
                "focus_node": down_node,
                "state": self.get_state(),
            }

        if scenario_name == "vector_clock_conflict":
            # Classic Dynamo / Ch 6 shopping cart divergence across a network partition
            key = "cart:user42"
            pref = self.ring.get_preference_list(key, self.n)
            self.put(key, "apples")
            # Split so primary[0] is in Group A and primary[1] is in Group B
            group_a = [pref[0]] + [
                nid for nid in sorted(self.nodes) if nid not in pref[:2]
            ][:2]
            group_b = [nid for nid in sorted(self.nodes) if nid not in group_a]
            self.configure(w=1, r=2, sloppy_quorum=False)
            self.set_partition(group_a, group_b)
            self.put(key, "apples, milk", coordinator_id=pref[0])
            self.put(key, "apples, bread", coordinator_id=pref[1])
            self.heal_partition()
            read_res = self.get(key, coordinator_id=pref[0])
            return {
                "scenario": "vector_clock_conflict",
                "title": "Vector Clocks & Sibling Conflict Detection",
                "explanation": (
                    f"'{key}' started as 'apples' on {pref}. During a network partition "
                    f"({group_a} vs {group_b}), both sides accepted concurrent writes with W=1. "
                    f"After healing, GET '{key}' compared Vector Clocks and detected {len(read_res['versions'])} "
                    f"concurrent siblings! Use the Conflict Resolver in the client panel to reconcile them."
                ),
                "focus_key": key,
                "read_result": read_res,
                "state": self.get_state(),
            }

        if scenario_name == "merkle_anti_entropy":
            # Create divergence between two replicas of the same key range
            self.configure(n=3, w=2, r=2, sloppy_quorum=False)
            sample_keys = [
                ("user:100", "Ada"),
                ("user:101", "Grace"),
                ("user:102", "Alan"),
                ("order:900", "paid"),
                ("order:901", "shipped"),
            ]
            for k, v in sample_keys[:3]:
                self.put(k, v)
            # Take S2 down with strict quorum (no hints) so it misses newer writes
            self.stop_node("S2")
            for k, v in sample_keys[3:]:
                self.put(k, v)
            self.put("user:100", "Ada Lovelace")
            self.start_node("S2")
            # Pick a healthy peer that shares keys with S2
            peer = "S0"
            for k, _ in sample_keys:
                pref = self.ring.get_preference_list(k, self.n)
                if "S2" in pref:
                    peer = next(n for n in pref if n != "S2")
                    break
            diff_preview = self.merkle_compare(peer, "S2")
            return {
                "scenario": "merkle_anti_entropy",
                "title": "Permanent Failure Recovery: Merkle Tree Anti-Entropy",
                "explanation": (
                    f"Node S2 was offline without sloppy quorum and missed writes. "
                    f"Comparing Merkle Trees between {peer} and S2 identifies the exact "
                    f"{len(diff_preview['diff']['mismatched_buckets'])} diverged bucket(s) while skipping "
                    f"matching subtrees. Open the Failures & Merkle tab to run Anti-Entropy Sync!"
                ),
                "compare_pair": [peer, "S2"],
                "merkle_preview": diff_preview,
                "state": self.get_state(),
            }

        if scenario_name == "lsm_storage_path":
            # Populate enough writes to trigger MemTable flushes into SSTables + Bloom Filters
            self.configure(memtable_threshold=3)
            items = [
                ("profile:ada", "engineer"),
                ("profile:grace", "rear-admiral"),
                ("profile:linus", "kernel-dev"),
                ("profile:margaret", "apollo-lead"),
                ("profile:ken", "unix-author"),
                ("profile:barbara", "liskov-sub"),
                ("profile:leslie", "paxos-author"),
            ]
            for k, v in items:
                self.put(k, v)
            # Trigger a read so read_trace shows MemTable & Bloom Filter skips
            read_res = self.get("profile:ada")
            # Pick a node that has at least 1 SSTable
            target_node = max(
                self.nodes.values(), key=lambda nd: len(nd.storage.sstables)
            ).node_id
            return {
                "scenario": "lsm_storage_path",
                "title": "LSM-Tree Storage Engine: WAL, MemTable, SSTables & Bloom Filters",
                "explanation": (
                    f"Inserted {len(items)} keys with MemTable flush threshold=3. "
                    f"Each write appended to the Commit Log (WAL), updated the MemTable, and flushed "
                    f"immutable sorted SSTables paired with Bloom Filters. Inspect {target_node} in the "
                    f"Storage Engine tab to see its WAL, MemTable, SSTables, and Bloom Filter bit array!"
                ),
                "focus_key": "profile:ada",
                "focus_node": target_node,
                "read_result": read_res,
                "state": self.get_state(),
            }

        if scenario_name == "gossip_failure":
            # Bring S4 down and run 2 gossip ticks so peers mark S4 SUSPECT
            self.gossip_step(rounds=2)
            self.stop_node("S4")
            self.gossip_step(rounds=2)
            return {
                "scenario": "gossip_failure",
                "title": "Gossip Protocol: Decentralized Failure Detection",
                "explanation": (
                    "Node S4 went DOWN after tick #2. Two gossip rounds later, peers noticed S4's "
                    "heartbeat stopped increasing and transitioned S4 to SUSPECT. Click 'Step Gossip +1' "
                    "twice more in the Failures & Merkle tab to watch peers mark S4 as DOWN!"
                ),
                "focus_node": "S4",
                "state": self.get_state(),
            }

        raise ValueError(f"Unknown scenario '{scenario_name}'")

    # ------------------------------------------------------------------
    # Full Cluster State Snapshot (for API & Web Explorer)
    # ------------------------------------------------------------------
    def get_state(self) -> dict:
        all_keys: Dict[str, dict] = {}
        for nid, node in sorted(self.nodes.items()):
            for key, versions in node.storage.all_items().items():
                entry = all_keys.setdefault(
                    key,
                    {
                        "key": key,
                        "position": self.ring.get_key_position(key),
                        "angle_deg": round(
                            (self.ring.get_key_position(key) / RING_SPACE) * 360.0, 2
                        ),
                        "preference_list": self.ring.get_preference_list(key, self.n),
                        "replicas": {},
                    },
                )
                entry["replicas"][nid] = [v.to_dict() for v in versions]

        return {
            "config": self.get_config(),
            "partition_active": self.partition_active,
            "gossip_tick": self.gossip_tick_count,
            "ring": self.ring.get_ring_state(),
            "nodes": {nid: node.to_dict() for nid, node in sorted(self.nodes.items())},
            "gossip_tables": {
                nid: m.to_dict() for nid, m in sorted(self.gossip.items())
            },
            "keys": sorted(all_keys.values(), key=lambda item: item["key"]),
            "last_operation": self.last_operation,
            "event_log": list(reversed(self.event_log[-30:])),
        }
