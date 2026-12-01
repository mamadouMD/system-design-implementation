#!/usr/bin/env python3
"""Interactive Terminal Walkthrough for Chapter 6: Design a Key-Value Store.

Run with:
  python3 cli_demo.py         # step interactively with Enter
  python3 cli_demo.py --auto  # run all demonstrations continuously
"""

from __future__ import annotations

import argparse
import sys
from kvstore import DistributedKVCluster


def banner(step: int, title: str) -> None:
    line = "=" * 72
    print(f"\n{line}\n  [{step}/6] {title}\n{line}")


def pause(auto: bool) -> None:
    if not auto:
        input("\nPress Enter to continue to the next concept...")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Chapter 6 (Design a Key-Value Store) interactive CLI walkthrough"
    )
    parser.add_argument(
        "--auto",
        action="store_true",
        help="Run all steps automatically without waiting for Enter",
    )
    args = parser.parse_args()

    cluster = DistributedKVCluster(n=3, w=2, r=2, virtual_nodes=3, memtable_threshold=3)

    # 1. Consistent Hashing & Replication
    banner(1, "Data Partitioning & Replication (Consistent Hashing + Virtual Nodes)")
    sample_keys = ["user:ada", "user:grace", "cart:42", "session:99"]
    for k in sample_keys:
        pos = cluster.ring.get_key_position(k)
        pref = cluster.ring.get_preference_list(k, cluster.n)
        print(f"  key={k:<12} hash={pos:<10} -> N=3 unique replicas: {pref}")
    pause(args.auto)

    # 2. Quorum Consensus (N, W, R)
    banner(2, "Tunable Consistency: Quorum Consensus (N=3, W=2, R=2 -> W+R > N)")
    put_res = cluster.put("user:ada", "Ada Lovelace")
    print(
        f"  PUT user:ada='Ada Lovelace' via {put_res['coordinator']} "
        f"clock={put_res['version']['clock_str']} acks={put_res['acks']}"
    )
    get_res = cluster.get("user:ada")
    print(
        f"  GET user:ada via {get_res['coordinator']} "
        f"responses={get_res['responded_nodes']} -> '{get_res['versions'][0]['value']}'"
    )
    pause(args.auto)

    # 3. Sloppy Quorum & Hinted Handoff
    banner(3, "Temporary Failure: Sloppy Quorum & Hinted Handoff")
    pref = cluster.ring.get_preference_list("session:99", 3)
    down_node = pref[1]
    cluster.stop_node(down_node)
    print(f"  Stopped primary replica {down_node} (preference list={pref})")
    sloppy_put = cluster.put("session:99", "active-checkout")
    hint = sloppy_put["hints_written"][0]
    print(
        f"  PUT succeeded (W={cluster.w}) via stand-in {hint['holder']} "
        f"holding hint for {hint['intended_for']}!"
    )
    rec = cluster.start_node(down_node)
    print(f"  Restarted {down_node} -> delivered {len(rec['hints_delivered'])} hint(s) automatically.")
    pause(args.auto)

    # 4. Vector Clocks & Conflict Resolution
    banner(4, "Versioning & Inconsistency Resolution (Vector Clocks)")
    res = cluster.run_scenario("vector_clock_conflict")
    print(f"  {res['explanation']}")
    read_res = res["read_result"]
    for idx, v in enumerate(read_res["versions"], 1):
        print(f"    Sibling {idx}: value='{v['value']}' clock={v['clock_str']}")
    merged = read_res["merged_clock"]
    resolved = cluster.resolve_conflict("cart:user42", "apples, milk, bread", merged)
    print(
        f"  Client reconciled -> value='{resolved['value']}' "
        f"new clock={resolved['version']['clock_str']}"
    )
    pause(args.auto)

    # 5. Gossip Failure Detection & Merkle Tree Anti-Entropy
    banner(5, "Failure Detection (Gossip) & Permanent Failure Sync (Merkle Trees)")
    cluster.run_scenario("merkle_anti_entropy")
    pair = ["S0", "S2"]
    for k in ["user:100", "order:900", "order:901"]:
        p = cluster.ring.get_preference_list(k, cluster.n)
        if "S2" in p:
            pair = [next(n for n in p if n != "S2"), "S2"]
            break
    sync = cluster.anti_entropy_sync(pair[0], pair[1])
    print(
        f"  Merkle diff {pair[0]} <-> {pair[1]}: "
        f"mismatched_buckets={sync['before']['diff']['mismatched_buckets']}, "
        f"skipped_subtrees={sync['before']['diff']['skipped_subtrees']}"
    )
    print(
        f"  Synced keys: {[k['key'] for k in sync['synced_keys']]} | "
        f"In sync after? {sync['after']['diff']['in_sync']}"
    )
    pause(args.auto)

    # 6. LSM-Tree Storage Engine
    banner(6, "Single-Node Storage Engine: WAL -> MemTable -> SSTables + Bloom Filter")
    lsm = cluster.run_scenario("lsm_storage_path")
    focus = lsm["focus_node"]
    st = cluster.nodes[focus].storage.to_dict()
    print(
        f"  Node {focus}: WAL entries={st['wal_count']}, "
        f"MemTable keys={st['memtable_size']}/{st['memtable_threshold']}, "
        f"SSTables on disk={st['sstable_count']}"
    )
    vals, trace = cluster.nodes[focus].local_get("profile:ada")
    print(
        f"  Read trace for 'profile:ada' on {focus}: "
        f"memtable_hit={trace['memtable_hit']}, "
        f"bloom_skips={trace['bloom_skips']}, disk_reads={trace['disk_reads']}"
    )
    print("\nAll 6 Chapter 6 concepts demonstrated successfully!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
