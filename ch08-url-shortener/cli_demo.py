#!/usr/bin/env python3
"""Interactive Terminal Walkthrough for Chapter 8: Design a URL Shortener.

Run with:
  python3 cli_demo.py         # step interactively with Enter
  python3 cli_demo.py --auto  # run all 6 demonstrations continuously
"""

from __future__ import annotations

import argparse
import sys

from shortener import URLShortenerService, explain_base62
from shortener.service import compute_capacity_estimate


def banner(step: int, title: str) -> None:
    line = "=" * 72
    print(f"\n{line}\n  [{step}/6] {title}\n{line}")


def pause(auto: bool) -> None:
    if not auto:
        input("\nPress Enter to continue to the next concept...")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Chapter 8 (Design a URL Shortener) interactive CLI walkthrough"
    )
    parser.add_argument(
        "--auto",
        action="store_true",
        help="Run all steps automatically without waiting for Enter",
    )
    args = parser.parse_args()

    svc = URLShortenerService()

    # 1. Back-of-the-Envelope Estimation (62^7)
    banner(1, "Back-of-the-Envelope Estimation (100M URLs/day × 10 years)")
    est = compute_capacity_estimate()
    print(f"  Write QPS: {est['write_qps']} req/s (Peak: {est['peak_write_qps']} req/s)")
    print(f"  Read QPS (10:1): {est['read_qps']} req/s")
    print(f"  10-year records: {est['total_urls_human']} (~{est['storage_tb']} TB @ 100B/record)")
    print(f"  Minimum Base62 length n: {est['min_short_length']} (62^7 = 3.52 Trillion)")
    pause(args.auto)

    # 2. Base62 Conversion & Snowflake IDs
    banner(2, "URL Shortening — Approach 2: Base62 Conversion (11157 → 2TX) & Snowflake")
    math = explain_base62(11157)
    for s in math["steps"]:
        print(
            f"    {s['dividend']:>5} ÷ 62 = {s['quotient']:>3}  rem {s['remainder']:>2}  -> '{s['symbol']}'"
        )
    print(f"  Result: {math['expansion']}  =>  '{math['encoded']}'")
    snow = svc.shorten("https://github.com/mamadouMD/system-design-implementation", strategy="base62_snowflake", bypass_rate_limit=True)
    sf = snow["strategy_details"]["snowflake"]
    print(f"  64-bit Snowflake ID: {sf['id']} -> Base62 '{sf['base62']}' (DC={sf['datacenter_id']}, Machine={sf['machine_id']})")
    pause(args.auto)

    # 3. Hash + Collision Resolution + Bloom Filter
    banner(3, "URL Shortening — Approach 1: Hash + Collision Resolution & Bloom Filter")
    svc.run_scenario("hash_collision")
    for att in svc.last_write_trace["strategy_details"]["attempts"]:
        status = "COLLISION! Append salt & re-hash" if att["collision"] else "FREE (Bloom skip DB!)"
        print(
            f"    Attempt #{att['attempt']}: candidate='{att['candidate_short']}' "
            f"bloom_maybe={att['bloom_might_contain']} db_checked={att['db_checked']} -> {status}"
        )
    pause(args.auto)

    # 4. HTTP 301 vs 302 Redirects
    banner(4, "HTTP 301 (Moved Permanently) vs HTTP 302 (Found) Redirects")
    svc.run_scenario("redirect_301_vs_302")
    for rec in svc.db.list_all():
        print(
            f"    /{rec.short_url:<8} HTTP {rec.redirect_code} | server clicks recorded={rec.click_count} | {rec.long_url}"
        )
    print(f"    Browser 301 cache bypassed server {svc.browser_cache_hits} time(s)!")
    pause(args.auto)

    # 5. LRU Cache Hits, Misses & Evictions
    banner(5, "Read Path Scaling: In-Memory LRU Cache + SQLite Database")
    svc.run_scenario("lru_cache_eviction")
    c = svc.cache.to_dict()
    print(
        f"  Cache capacity={c['capacity']} | hits={c['hits']} misses={c['misses']} "
        f"evictions={c['evictions']} (hit rate {c['hit_rate_pct']}%)"
    )
    print(f"  MRU -> LRU order: {[i['short_url'] for i in c['items_mru_to_lru']]}")
    pause(args.auto)

    # 6. Rate Limiter Burst Protection
    banner(6, "Wrap-Up: Token Bucket Rate Limiter (Preventing Shorten Abuse)")
    res = svc.run_scenario("rate_limiter_burst")
    for item in res["burst"]["results"]:
        print(
            f"    Req #{item['request_num']}: HTTP {item['status_code']} "
            f"(tokens_left={item['tokens_remaining']})"
        )

    print("\nAll 6 Chapter 8 concepts demonstrated successfully!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
