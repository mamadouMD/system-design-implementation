"""Comprehensive unit & integration tests for Chapter 6: Distributed Key-Value Store."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from kvstore import (
    BloomFilter,
    ConsistentHashRing,
    DistributedKVCluster,
    GossipStatus,
    MerkleTree,
    StorageEngine,
    VectorClock,
    VersionedValue,
)
from kvstore.vector_clock import reconcile_versions


class TestConsistentHashing(unittest.TestCase):
    def test_preference_list_returns_unique_physical_nodes(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_server=5)
        for nid in ["S0", "S1", "S2", "S3", "S4"]:
            ring.add_node(nid)

        for i in range(50):
            pref = ring.get_preference_list(f"key:{i}", count=3)
            self.assertEqual(len(pref), 3)
            self.assertEqual(len(set(pref)), 3, "Replicas must be unique physical nodes")

    def test_adding_node_preserves_most_key_mappings(self) -> None:
        ring = ConsistentHashRing(virtual_nodes_per_server=10)
        for nid in ["S0", "S1", "S2", "S3"]:
            ring.add_node(nid)

        keys = [f"item:{i}" for i in range(400)]
        before = {k: ring.get_preference_list(k, 1)[0] for k in keys}
        ring.add_node("S4")
        after = {k: ring.get_preference_list(k, 1)[0] for k in keys}

        moved = sum(1 for k in keys if before[k] != after[k])
        # With 4 -> 5 nodes, ideally ~20% move; verify well below naive modulo rehashing (~80%)
        self.assertLess(moved / len(keys), 0.40)


class TestVectorClock(unittest.TestCase):
    def test_causal_ordering_and_concurrency(self) -> None:
        c0 = VectorClock()
        c1 = c0.increment("S1")
        c2 = c1.increment("S1")
        c3 = c1.increment("S2")

        self.assertEqual(c1.compare(c1), "EQUAL")
        self.assertEqual(c1.compare(c2), "ANCESTOR")
        self.assertEqual(c2.compare(c1), "DESCENDANT")
        self.assertEqual(c2.compare(c3), "CONCURRENT")

        merged = VectorClock.merge([c2, c3])
        self.assertEqual(merged.to_dict(), {"S1": 2, "S2": 1})
        self.assertEqual(merged.compare(c2), "DESCENDANT")
        self.assertEqual(merged.compare(c3), "DESCENDANT")

    def test_reconcile_versions_drops_stale_keeps_siblings(self) -> None:
        v1 = VersionedValue("apples", VectorClock({"S1": 1}))
        v2 = VersionedValue("apples, milk", VectorClock({"S1": 2}))
        v3 = VersionedValue("apples, bread", VectorClock({"S1": 1, "S2": 1}))

        survivors = reconcile_versions([v1, v2, v3])
        self.assertEqual(len(survivors), 2)
        self.assertEqual({s.value for s in survivors}, {"apples, milk", "apples, bread"})


class TestBloomFilterAndStorageEngine(unittest.TestCase):
    def test_bloom_filter_zero_false_negatives(self) -> None:
        bf = BloomFilter(size=128, num_hashes=3)
        keys = [f"user:{i}" for i in range(25)]
        for k in keys:
            bf.add(k)
        for k in keys:
            self.assertTrue(bf.might_contain(k))

    def test_lsm_write_flush_read_and_wal_crash_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "S0"
            engine = StorageEngine("S0", data_dir=data_dir, memtable_threshold=3)

            # First 3 writes trigger automatic SSTable flush
            for idx, val in enumerate(["alpha", "beta", "gamma"]):
                res = engine.put(f"k{idx}", VersionedValue(val, VectorClock({"S0": idx + 1})))
                if idx == 2:
                    self.assertIsNotNone(res["flushed_sstable"])

            self.assertEqual(len(engine.sstables), 1)
            self.assertEqual(len(engine.memtable), 0)

            # Write 1 more key -> stays in MemTable + Commit Log (WAL)
            engine.put("k_mem", VersionedValue("delta", VectorClock({"S0": 4})))
            self.assertEqual(len(engine.memtable), 1)

            # Read trace for MemTable key & absent key (Bloom filter skip)
            vals, trace_mem = engine.get_with_trace("k_mem")
            self.assertEqual(vals[0].value, "delta")
            self.assertTrue(trace_mem["memtable_hit"])

            missing, trace_miss = engine.get_with_trace("definitely_not_here_xyz")
            self.assertEqual(missing, [])
            self.assertGreaterEqual(trace_miss["bloom_skips"] + trace_miss["disk_reads"], 1)

            # Simulate crash and restart -> WAL must restore k_mem and SSTables must reload
            recovered = StorageEngine("S0", data_dir=data_dir, memtable_threshold=3)
            self.assertEqual(len(recovered.sstables), 1)
            self.assertEqual(recovered.get("k0")[0].value, "alpha")
            self.assertEqual(recovered.get("k_mem")[0].value, "delta")

            # Compaction merges multiple SSTables cleanly
            recovered.put("k0", VersionedValue("alpha-v2", VectorClock({"S0": 10})))
            recovered.flush()
            self.assertEqual(len(recovered.sstables), 2)
            compacted = recovered.compact()
            self.assertIsNotNone(compacted)
            self.assertEqual(len(recovered.sstables), 1)
            self.assertEqual(recovered.get("k0")[0].value, "alpha-v2")


class TestMerkleTree(unittest.TestCase):
    def test_merkle_tree_identifies_only_mismatched_buckets(self) -> None:
        base = {
            f"k{i}": [VersionedValue(f"v{i}", VectorClock({"S0": 1}))]
            for i in range(10)
        }
        diverged = dict(base)
        diverged["k3"] = [VersionedValue("v3-updated", VectorClock({"S0": 2}))]

        t1 = MerkleTree(base, num_buckets=8)
        t2 = MerkleTree(diverged, num_buckets=8)
        diff = t1.diff(t2)

        self.assertFalse(diff["in_sync"])
        self.assertEqual(len(diff["mismatched_buckets"]), 1)
        self.assertIn("k3", diff["mismatched_keys"])
        self.assertGreater(len(diff["skipped_subtrees"]), 0)

        # Identical trees compare only the root!
        same = t1.diff(MerkleTree(base, num_buckets=8))
        self.assertTrue(same["in_sync"])
        self.assertEqual(same["nodes_compared"], 1)


class TestDistributedKVCluster(unittest.TestCase):
    def test_quorum_put_get_and_strict_failure(self) -> None:
        cluster = DistributedKVCluster(n=3, w=2, r=2, sloppy_quorum=False)
        res = cluster.put("user:1", "Alice")
        self.assertTrue(res["ok"])
        self.assertEqual(res["ack_count"], 3)

        # Take 2 of 3 primary replicas down -> strict W=2 must fail
        pref = res["preference_list"]
        cluster.stop_node(pref[1])
        cluster.stop_node(pref[2])
        fail_res = cluster.put("user:1", "Alice-v2", coordinator_id=pref[0])
        self.assertFalse(fail_res["ok"])

    def test_sloppy_quorum_and_hinted_handoff_recovery(self) -> None:
        cluster = DistributedKVCluster(n=3, w=2, r=2, sloppy_quorum=True)
        pref = cluster.ring.get_preference_list("order:55", 3)
        down_primary = pref[1]
        cluster.stop_node(down_primary)

        write_res = cluster.put("order:55", "confirmed")
        self.assertTrue(write_res["ok"])
        self.assertTrue(write_res["sloppy_quorum_used"])
        self.assertEqual(len(write_res["hints_written"]), 1)
        holder = write_res["hints_written"][0]["holder"]
        self.assertEqual(cluster.nodes[holder].total_hints_count(), 1)

        # Bring down_primary back up -> hint is handed off automatically
        rec = cluster.start_node(down_primary)
        self.assertEqual(len(rec["hints_delivered"]), 1)
        self.assertEqual(cluster.nodes[holder].total_hints_count(), 0)
        self.assertEqual(cluster.nodes[down_primary].storage.get("order:55")[0].value, "confirmed")

    def test_partition_creates_vector_clock_conflict_and_client_resolves(self) -> None:
        cluster = DistributedKVCluster(n=3, w=1, r=2, sloppy_quorum=False)
        key = "cart:42"
        pref = cluster.ring.get_preference_list(key, 3)

        self.assertTrue(cluster.put(key, "apples")["ok"])

        group_a = [pref[0]]
        group_b = [nid for nid in cluster.nodes if nid != pref[0]]
        cluster.set_partition(group_a, group_b)

        self.assertTrue(cluster.put(key, "apples, milk", coordinator_id=pref[0])["ok"])
        self.assertTrue(cluster.put(key, "apples, bread", coordinator_id=pref[1])["ok"])

        cluster.heal_partition()
        read_res = cluster.get(key, coordinator_id=pref[0])
        self.assertTrue(read_res["ok"])
        self.assertTrue(read_res["conflict"])
        self.assertEqual(len(read_res["versions"]), 2)

        # Client reconciles siblings using merged_clock
        resolve_res = cluster.resolve_conflict(
            key, "apples, milk, bread", read_res["merged_clock"], coordinator_id=pref[0]
        )
        self.assertTrue(resolve_res["ok"])

        after = cluster.get(key, coordinator_id=pref[0])
        self.assertFalse(after["conflict"])
        self.assertEqual(after["versions"][0]["value"], "apples, milk, bread")

    def test_gossip_detects_down_node(self) -> None:
        cluster = DistributedKVCluster(seed=7)
        cluster.gossip_step(rounds=2)
        cluster.stop_node("S5")
        cluster.gossip_step(rounds=5)

        statuses = [
            cluster.gossip[nid].table["S5"].status
            for nid in cluster.nodes
            if nid != "S5"
        ]
        self.assertTrue(all(s == GossipStatus.DOWN for s in statuses))

    def test_merkle_anti_entropy_syncs_diverged_replicas(self) -> None:
        cluster = DistributedKVCluster(n=3, w=2, r=2, sloppy_quorum=False)
        key = "invoice:77"
        pref = cluster.ring.get_preference_list(key, 3)

        cluster.put(key, "draft")
        cluster.stop_node(pref[2])
        cluster.put(key, "paid")
        cluster.start_node(pref[2])

        before = cluster.merkle_compare(pref[0], pref[2])
        self.assertFalse(before["diff"]["in_sync"])

        sync = cluster.anti_entropy_sync(pref[0], pref[2])
        self.assertTrue(sync["after"]["diff"]["in_sync"])
        self.assertEqual(cluster.nodes[pref[2]].storage.get(key)[0].value, "paid")


if __name__ == "__main__":
    unittest.main()
