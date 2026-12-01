"""Unit & integration tests for Chapter 8: Design a URL Shortener."""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from shortener import (
    LRUCache,
    SnowflakeIDGenerator,
    TokenBucketRateLimiter,
    URLShortenerService,
    base62_decode,
    base62_encode,
    explain_base62,
)
from shortener.service import compute_capacity_estimate


class TestBase62AndSnowflake(unittest.TestCase):
    def test_book_worked_example_11157_equals_2TX(self) -> None:
        self.assertEqual(base62_encode(11157), "2TX")
        self.assertEqual(base62_decode("2TX"), 11157)
        exp = explain_base62(11157)
        self.assertEqual(exp["encoded"], "2TX")
        self.assertEqual(len(exp["steps"]), 3)

    def test_roundtrip_edge_cases(self) -> None:
        for num in [0, 1, 61, 62, 3844, 2009215674938, 62**7 - 1]:
            encoded = base62_encode(num)
            self.assertEqual(base62_decode(encoded), num)

    def test_snowflake_ids_are_unique_and_monotonic(self) -> None:
        gen = SnowflakeIDGenerator(datacenter_id=3, machine_id=12)
        ids = [gen.next_id() for _ in range(250)]
        self.assertEqual(len(set(ids)), 250)
        self.assertEqual(ids, sorted(ids))


class TestLRUCacheAndRateLimiter(unittest.TestCase):
    def test_lru_evicts_least_recently_used(self) -> None:
        cache = LRUCache(capacity=2)
        cache.put("a", {"long_url": "https://a.test", "redirect_code": 302})
        cache.put("b", {"long_url": "https://b.test", "redirect_code": 302})
        # Touch 'a' so 'b' becomes LRU
        self.assertIsNotNone(cache.get("a"))
        evicted = cache.put("c", {"long_url": "https://c.test", "redirect_code": 302})
        self.assertEqual(evicted, "b")
        self.assertIsNone(cache.get("b"))
        self.assertIsNotNone(cache.get("a"))
        self.assertIsNotNone(cache.get("c"))

    def test_token_bucket_blocks_burst_over_capacity(self) -> None:
        rl = TokenBucketRateLimiter(capacity=3, refill_rate_per_sec=0.1)
        self.assertTrue(rl.allow("ip1")["allowed"])
        self.assertTrue(rl.allow("ip1")["allowed"])
        self.assertTrue(rl.allow("ip1")["allowed"])
        blocked = rl.allow("ip1")
        self.assertFalse(blocked["allowed"])
        self.assertGreater(blocked["retry_after_sec"], 0)


class TestURLShortenerService(unittest.TestCase):
    def test_hash_collision_resolution_appends_salt(self) -> None:
        svc = URLShortenerService()
        res = svc.run_scenario("hash_collision")
        trace = svc.last_write_trace
        self.assertIsNotNone(trace)
        assert trace is not None
        self.assertTrue(trace["ok"])
        self.assertEqual(trace["strategy_details"]["collision_count"], 1)
        self.assertEqual(len(trace["strategy_details"]["attempts"]), 2)
        self.assertTrue(trace["strategy_details"]["attempts"][0]["collision"])
        self.assertFalse(trace["strategy_details"]["attempts"][1]["collision"])
        self.assertEqual(res["focus_short"], trace["record"]["short_url"])

    def test_301_browser_cache_bypasses_server_while_302_tracks_every_click(self) -> None:
        svc = URLShortenerService()
        r301 = svc.shorten("https://a.test", redirect_code=301, bypass_rate_limit=True)
        r302 = svc.shorten("https://b.test", redirect_code=302, bypass_rate_limit=True)
        k301 = r301["record"]["short_url"]
        k302 = r302["record"]["short_url"]

        for _ in range(4):
            svc.resolve(k301, use_browser_cache=True)
            svc.resolve(k302, use_browser_cache=True)

        self.assertEqual(svc.db.get_by_short(k301).click_count, 1)
        self.assertEqual(svc.db.get_by_short(k302).click_count, 4)

    def test_sqlite_persistence_and_ttl_expiration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / "urls.db"
            svc1 = URLShortenerService(db_path=db_file)
            created = svc1.shorten(
                "https://persistent.example/page",
                custom_alias="docs-ch8",
                bypass_rate_limit=True,
            )
            self.assertEqual(created["record"]["short_url"], "docs-ch8")
            svc1.db.close()

            svc2 = URLShortenerService(db_path=db_file)
            resolved = svc2.resolve("docs-ch8")
            self.assertTrue(resolved["ok"])
            self.assertEqual(resolved["long_url"], "https://persistent.example/page")
            self.assertTrue(resolved["db_hit"])

            # Expired URL returns HTTP 410 Gone
            svc2.db.insert(
                record_id=999_999,
                short_url="expired1",
                long_url="https://old.example",
                strategy="custom_alias",
                expires_at=time.time() - 5,
            )
            gone = svc2.resolve("expired1")
            self.assertFalse(gone["ok"])
            self.assertEqual(gone["status_code"], 410)
            svc2.db.close()

    def test_capacity_estimator_matches_chapter_8_numbers(self) -> None:
        est = compute_capacity_estimate(
            daily_new_urls=100_000_000, read_write_ratio=10, retention_years=10
        )
        self.assertEqual(est["min_short_length"], 7)
        self.assertEqual(est["total_urls"], 365_000_000_000)
        self.assertAlmostEqual(est["write_qps"], 1157.4, places=1)


class TestHTTPRestAPI(unittest.TestCase):
    """End-to-end tests against the real HTTP server (as used by Postman & browsers)."""

    def test_postman_crud_and_real_301_302_redirect_headers(self) -> None:
        import http.client
        import json
        import threading
        from http.server import ThreadingHTTPServer
        from web.server import ShortenerAppState, make_handler

        app_state = ShortenerAppState(db_path=None)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app_state))
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)

            # 1. POST /api/v1/data/shorten -> 201 Created
            payload = json.dumps(
                {
                    "longUrl": "https://example.com/postman-test",
                    "customAlias": "pm-301",
                    "redirectCode": 301,
                }
            )
            conn.request(
                "POST",
                "/api/v1/data/shorten",
                body=payload,
                headers={"Content-Type": "application/json"},
            )
            resp = conn.getresponse()
            body = json.loads(resp.read().decode())
            self.assertEqual(resp.status, 201)
            self.assertEqual(body["shortKey"], "pm-301")
            self.assertEqual(body["redirectCode"], 301)

            # 2. Duplicate custom alias -> 409 Conflict
            conn.request(
                "POST",
                "/api/v1/data/shorten",
                body=payload,
                headers={"Content-Type": "application/json"},
            )
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 409)

            # 3. GET /api/v1/pm-301 -> real 301 Moved Permanently with diagnostic headers
            conn.request(
                "GET",
                "/api/v1/pm-301",
                headers={"User-Agent": "PostmanRuntime/7.40.0"},
            )
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 301)
            self.assertEqual(resp.getheader("Location"), "https://example.com/postman-test")
            self.assertEqual(resp.getheader("X-Shortener-Cache"), "HIT")
            self.assertEqual(resp.getheader("X-Shortener-Clicks"), "1")

            # 4. GET /api/v1/urls/pm-301/analytics -> records real User-Agent
            conn.request("GET", "/api/v1/urls/pm-301/analytics")
            resp = conn.getresponse()
            analytics = json.loads(resp.read().decode())
            self.assertEqual(resp.status, 200)
            self.assertEqual(analytics["total_clicks"], 1)
            self.assertEqual(analytics["recent_clicks"][0]["user_agent"], "PostmanRuntime/7.40.0")

            # 5. GET /api/v1/urls -> lists URLs from DB
            conn.request("GET", "/api/v1/urls")
            resp = conn.getresponse()
            listed = json.loads(resp.read().decode())
            self.assertEqual(resp.status, 200)
            self.assertTrue(any(u["short_url"] == "pm-301" for u in listed["urls"]))

            # 6. DELETE /api/v1/urls/pm-301 -> deletes from DB & cache
            conn.request("DELETE", "/api/v1/urls/pm-301")
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 200)

            # 7. Subsequent redirect -> 404 Not Found
            conn.request("GET", "/api/v1/pm-301")
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 404)
            conn.close()
        finally:
            server.shutdown()
            server.server_close()
            app_state.service.db.close()


if __name__ == "__main__":
    unittest.main()
