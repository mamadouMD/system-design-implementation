"""Chapter 6: Distributed Key-Value Store (Alex Xu - System Design Interview).

Core educational implementation covering:
- Data partitioning via consistent hashing with virtual nodes
- Replication & tunable quorum consensus (N, W, R)
- Versioning & conflict detection via vector clocks
- Failure detection via gossip protocol (heartbeat counters)
- Temporary failure handling via sloppy quorum & hinted handoff
- Permanent failure recovery via Merkle tree anti-entropy
- Local storage engine via LSM-Tree (Commit Log/WAL, MemTable, SSTables, Bloom Filters)
"""

from .bloom_filter import BloomFilter
from .cluster import DistributedKVCluster
from .consistent_hashing import ConsistentHashRing, VirtualNode
from .gossip import GossipStatus
from .merkle_tree import MerkleTree
from .node import StorageNode
from .storage_engine import StorageEngine
from .vector_clock import VectorClock, VersionedValue

__all__ = [
    "BloomFilter",
    "ConsistentHashRing",
    "DistributedKVCluster",
    "GossipStatus",
    "MerkleTree",
    "StorageEngine",
    "StorageNode",
    "VectorClock",
    "VersionedValue",
    "VirtualNode",
]
