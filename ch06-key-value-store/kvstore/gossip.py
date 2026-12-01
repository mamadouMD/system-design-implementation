"""Gossip Protocol for Decentralized Failure Detection.

Chapter 6 — Handling Failures (Failure Detection):
- Rather than all-to-all multicasting or a single central health monitor, every node
  maintains a local Membership List storing (node_id, heartbeat_counter, last_updated_tick).
- Every tick, each healthy node:
  1. Increments its own heartbeat counter.
  2. Sends its membership list to a small random subset (fanout) of reachable peers.
  3. Peers merge received lists by keeping the maximum heartbeat counter per member.
  4. If a member's heartbeat has not increased for `suspect_threshold` ticks -> SUSPECT;
     for `down_threshold` ticks -> DOWN.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, List


class GossipStatus(str, Enum):
    ALIVE = "ALIVE"
    SUSPECT = "SUSPECT"
    DOWN = "DOWN"


@dataclass
class MemberHeartbeat:
    """Single row in a node's gossip membership table."""

    node_id: str
    heartbeat: int = 0
    last_updated_tick: int = 0
    status: GossipStatus = GossipStatus.ALIVE

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "heartbeat": self.heartbeat,
            "last_updated_tick": self.last_updated_tick,
            "status": self.status.value,
        }


class GossipMember:
    """Per-node gossip state & heartbeat table."""

    def __init__(
        self,
        node_id: str,
        peers: List[str],
        suspect_threshold: int = 2,
        down_threshold: int = 4,
    ) -> None:
        self.node_id = node_id
        self.suspect_threshold = suspect_threshold
        self.down_threshold = down_threshold
        self.table: Dict[str, MemberHeartbeat] = {
            peer: MemberHeartbeat(node_id=peer, heartbeat=0, last_updated_tick=0)
            for peer in sorted(peers)
        }

    def add_peer(self, peer_id: str, current_tick: int = 0) -> None:
        if peer_id not in self.table:
            self.table[peer_id] = MemberHeartbeat(
                node_id=peer_id, heartbeat=0, last_updated_tick=current_tick
            )

    def remove_peer(self, peer_id: str) -> None:
        self.table.pop(peer_id, None)

    def increment_self(self, current_tick: int) -> None:
        entry = self.table[self.node_id]
        entry.heartbeat += 1
        entry.last_updated_tick = current_tick
        entry.status = GossipStatus.ALIVE

    def merge_from(
        self, incoming: Dict[str, MemberHeartbeat], current_tick: int
    ) -> List[str]:
        """Merge a peer's membership table by adopting strictly newer heartbeats."""
        updated_members: List[str] = []
        for member_id, remote_entry in incoming.items():
            if member_id not in self.table:
                self.table[member_id] = MemberHeartbeat(
                    node_id=member_id,
                    heartbeat=remote_entry.heartbeat,
                    last_updated_tick=current_tick,
                    status=GossipStatus.ALIVE,
                )
                updated_members.append(member_id)
                continue

            local_entry = self.table[member_id]
            if remote_entry.heartbeat > local_entry.heartbeat:
                local_entry.heartbeat = remote_entry.heartbeat
                local_entry.last_updated_tick = current_tick
                local_entry.status = GossipStatus.ALIVE
                updated_members.append(member_id)
        return updated_members

    def evaluate_timeouts(self, current_tick: int) -> List[dict]:
        """Transition stale peers ALIVE -> SUSPECT -> DOWN based on heartbeat lag."""
        transitions: List[dict] = []
        for member_id, entry in self.table.items():
            if member_id == self.node_id:
                continue
            age = current_tick - entry.last_updated_tick
            old_status = entry.status
            if age >= self.down_threshold:
                entry.status = GossipStatus.DOWN
            elif age >= self.suspect_threshold:
                entry.status = GossipStatus.SUSPECT
            else:
                entry.status = GossipStatus.ALIVE

            if entry.status != old_status:
                transitions.append(
                    {
                        "observer": self.node_id,
                        "subject": member_id,
                        "from": old_status.value,
                        "to": entry.status.value,
                        "tick": current_tick,
                    }
                )
        return transitions

    def to_dict(self) -> dict:
        return {
            member_id: entry.to_dict()
            for member_id, entry in sorted(self.table.items())
        }


def run_gossip_round(
    members: Dict[str, GossipMember],
    is_node_up: Callable[[str], bool],
    can_communicate: Callable[[str, str], bool],
    current_tick: int,
    fanout: int = 2,
    rng: random.Random | None = None,
) -> dict:
    """Execute a single decentralized gossip round across all UP nodes."""
    rand = rng or random.Random()
    exchanges: List[dict] = []
    transitions: List[dict] = []

    up_nodes = [nid for nid in sorted(members.keys()) if is_node_up(nid)]

    # 1. Every UP node increments its own heartbeat
    for nid in up_nodes:
        members[nid].increment_self(current_tick)

    # 2. Each UP node gossips its table to `fanout` random peers
    for sender_id in up_nodes:
        candidates = [nid for nid in sorted(members.keys()) if nid != sender_id]
        chosen = rand.sample(candidates, k=min(fanout, len(candidates)))
        for receiver_id in chosen:
            if not is_node_up(receiver_id) or not can_communicate(
                sender_id, receiver_id
            ):
                exchanges.append(
                    {
                        "from": sender_id,
                        "to": receiver_id,
                        "delivered": False,
                    }
                )
                continue
            updated = members[receiver_id].merge_from(
                members[sender_id].table, current_tick
            )
            exchanges.append(
                {
                    "from": sender_id,
                    "to": receiver_id,
                    "delivered": True,
                    "updated_heartbeats": updated,
                }
            )

    # 3. Every UP node evaluates suspect/down thresholds on its table
    for nid in up_nodes:
        transitions.extend(members[nid].evaluate_timeouts(current_tick))

    return {
        "tick": current_tick,
        "exchanges": exchanges,
        "transitions": transitions,
    }
