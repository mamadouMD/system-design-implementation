# Chapter 6: Design a Key-Value Store

A zero-dependency Python implementation and interactive visual explorer built to conceptualize **Chapter 6 (*Design a Key-Value Store*)** of Alex Xu's *System Design Interview: An Insider's Guide* (2020).

## Chapter 6 Concept-to-Code Map

| Book Section | Concept | Module | What to Look At |
| :--- | :--- | :--- | :--- |
| **Data Partitioning** | Consistent Hashing & Virtual Nodes | `kvstore/consistent_hashing.py` | `ConsistentHashRing`, `VirtualNode`, `hash_ring_position` |
| **Data Replication** | First `N` unique physical servers clockwise | `kvstore/consistent_hashing.py` | `get_preference_list(key, count)` skipping duplicate vnodes |
| **Data Consistency** | Tunable Quorum Consensus (`N`, `W`, `R`) & CAP | `kvstore/cluster.py` | `DistributedKVCluster.put()`, `.get()`, `W + R > N` |
| **Inconsistency Resolution** | Versioning, Vector Clocks & Sibling Reconciliation | `kvstore/vector_clock.py` | `VectorClock.compare()`, `VectorClock.merge()`, `reconcile_versions()` |
| **Failure Detection** | Decentralized Gossip Protocol & Heartbeat Tables | `kvstore/gossip.py` | `GossipMember`, `run_gossip_round()` (`ALIVE → SUSPECT → DOWN`) |
| **Temporary Failures** | Sloppy Quorum & Hinted Handoff | `kvstore/cluster.py`, `kvstore/node.py` | Fallback stand-in routing on `put()`, `_deliver_hints_for()` on `start_node()` |
| **Permanent Failures** | Anti-Entropy Synchronization via Merkle Trees | `kvstore/merkle_tree.py` | `MerkleTree.diff()`, `DistributedKVCluster.anti_entropy_sync()` |
| **Write & Read Path** | LSM-Tree: Commit Log (WAL), MemTable, SSTables, Bloom Filters | `kvstore/storage_engine.py`, `kvstore/bloom_filter.py` | `StorageEngine.put()`, `.flush()`, `.compact()`, `.get_with_trace()`, `BloomFilter` |

## Running the Project

Everything runs on Python 3.10+ using only the standard library (no pip installs required):

```bash
# 1. Run unit & distributed scenario tests
python3 -m unittest discover -s tests -v

# 2. Run the interactive CLI walkthrough (or pass --auto)
python3 cli_demo.py
python3 cli_demo.py --auto

# 3. Launch the interactive visual web explorer
python3 -m web.server --port 8060
# Optional: pass --persist to save real WAL (commit.log) and SSTable JSON files under ./data/
```

## Recommended Hands-On Labs in the Visual Explorer

1. **Sloppy Quorum & Hinted Handoff**: Watch a primary replica go `DOWN`, see the coordinator route the write to the next healthy node clockwise with a queued hint, then bring the down node back `UP` to observe automatic hint delivery.
2. **Partition & Vector Clock Conflict**: Split the cluster into Group A and Group B, accept concurrent writes (`W=1`) on both sides, heal the partition, issue a `GET`, and resolve the detected concurrent siblings using the merged Vector Clock.
3. **Merkle Tree Anti-Entropy**: Compare two diverged replicas visually — matching subtrees are highlighted green and skipped while diverged paths narrow down to the exact mismatched leaf bucket(s).
4. **LSM-Tree & Bloom Filters**: Trigger MemTable flushes into immutable SSTables, inspect the Commit Log (WAL), and probe keys live against the 64-bit Bloom Filter array to see disk skips in action.
5. **Gossip Failure Detection**: Take a node `DOWN` and step gossip ticks one by one to observe how peers transition its status `ALIVE → SUSPECT → DOWN` without any central monitor.
