"""Core URL Shortener Service orchestrating all Chapter 8 components.

Implements Alex Xu's Chapter 8 (Design a URL Shortener):
- Two shortening strategies:
  1. Base62 Conversion (Sequential ID starting at 11157 -> '2TX', or 64-bit Snowflake ID)
  2. Hash + Collision Resolution (MD5 prefix + Bloom Filter pre-check + predefined-string retry)
- Redirect Read Path: Optional Browser 301 Cache -> In-memory LRU Cache -> SQLite Database
- HTTP 301 (Moved Permanently) vs 302 (Found) server load & analytics trade-off
- Token Bucket Rate Limiter protecting POST /shorten
- Back-of-the-envelope capacity estimator (QPS, storage, 62^n key space)
"""

from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import Dict, List, Optional

from .base62 import (
    SnowflakeIDGenerator,
    base62_encode,
    explain_base62,
    explain_snowflake_id,
)
from .bloom_filter import BloomFilter
from .cache import LRUCache, create_cache
from .database import URLDatabase, URLRecord, create_database
from .rate_limiter import TokenBucketRateLimiter

VALID_ALIAS_RE = re.compile(r"^[0-9a-zA-Z_-]{2,32}$")
PREDEFINED_SALT = "#tinyurl_salt"


def compute_capacity_estimate(
    daily_new_urls: int = 100_000_000,
    read_write_ratio: int = 10,
    retention_years: int = 10,
    avg_record_bytes: int = 100,
) -> dict:
    """Back-of-the-envelope calculations matching Alex Xu Chapter 8 Step 1."""
    daily_new_urls = max(1_000, int(daily_new_urls))
    read_write_ratio = max(1, int(read_write_ratio))
    retention_years = max(1, int(retention_years))
    avg_record_bytes = max(32, int(avg_record_bytes))

    write_qps = daily_new_urls / 86_400.0
    peak_write_qps = write_qps * 2.0
    read_qps = write_qps * read_write_ratio
    total_urls = daily_new_urls * 365 * retention_years
    total_bytes = total_urls * avg_record_bytes
    total_tb = total_bytes / (1024**4)
    total_gb = total_bytes / (1024**3)

    length_table = []
    min_length = 1
    found_min = False
    for n in range(1, 10):
        capacity = 62**n
        sufficient = capacity >= total_urls
        if sufficient and not found_min:
            min_length = n
            found_min = True
        length_table.append(
            {
                "n": n,
                "capacity": capacity,
                "capacity_human": _format_large(capacity),
                "sufficient": sufficient,
            }
        )

    return {
        "inputs": {
            "daily_new_urls": daily_new_urls,
            "read_write_ratio": read_write_ratio,
            "retention_years": retention_years,
            "avg_record_bytes": avg_record_bytes,
        },
        "write_qps": round(write_qps, 1),
        "peak_write_qps": round(peak_write_qps, 1),
        "read_qps": round(read_qps, 1),
        "total_urls": total_urls,
        "total_urls_human": _format_large(total_urls),
        "storage_gb": round(total_gb, 2),
        "storage_tb": round(total_tb, 2),
        "min_short_length": min_length,
        "length_table": length_table,
    }


def _format_large(n: int) -> str:
    if n >= 10**12:
        return f"{n / 10**12:.2f} Trillion"
    if n >= 10**9:
        return f"{n / 10**9:.2f} Billion"
    if n >= 10**6:
        return f"{n / 10**6:.2f} Million"
    if n >= 10**3:
        return f"{n / 10**3:.1f}K"
    return str(n)


class URLShortenerService:
    """Full-featured educational URL Shortener implementing Chapter 8 architecture."""

    def __init__(
        self,
        db_path: Optional[Path] = None,
        database_url: Optional[str] = None,
        redis_url: Optional[str] = None,
        cache_capacity: int = 8,
        rate_limit_capacity: int = 10,
        rate_limit_refill: float = 1.0,
        default_redirect_code: int = 302,
        hash_length: int = 7,
    ) -> None:
        self.db_path = Path(db_path) if db_path else None
        self.database_url = database_url
        self.redis_url = redis_url
        self.db = create_database(database_url=database_url, db_path=self.db_path)
        self.cache = create_cache(redis_url=redis_url, capacity=cache_capacity)
        self.bloom = BloomFilter(size=128, num_hashes=3)
        self.rate_limiter = TokenBucketRateLimiter(
            capacity=rate_limit_capacity, refill_rate_per_sec=rate_limit_refill
        )
        self.snowflake = SnowflakeIDGenerator(datacenter_id=1, machine_id=7)

        self.default_redirect_code = default_redirect_code if default_redirect_code in (301, 302) else 302
        self.hash_length = max(3, min(12, hash_length))
        self.deduplicate_long_url = False

        # Start sequential ID at 11157 so the very first sequential link encodes to "2TX"
        # (matching Alex Xu's Chapter 8 Base62 worked example!)
        self._seq_counter = 11156
        self._hash_id_counter = 900_000_000

        # Simulated browser-side 301 redirect cache for demonstrating 301 vs 302 trade-offs
        self.browser_301_cache: Dict[str, dict] = {}
        self.browser_cache_hits = 0

        self.event_log: List[dict] = []
        self._event_seq = 0
        self.last_write_trace: Optional[dict] = None
        self.last_read_trace: Optional[dict] = None

        # Warm Bloom filter from persisted DB rows if any exist
        for rec in self.db.list_all(limit=1000):
            self.bloom.add(rec.short_url)
            if rec.strategy == "base62_sequential" and rec.id > self._seq_counter:
                self._seq_counter = rec.id

    def _record_event(self, kind: str, summary: str, details: dict) -> dict:
        self._event_seq += 1
        ev = {
            "id": self._event_seq,
            "kind": kind,
            "summary": summary,
            "timestamp": round(time.time(), 3),
            "details": details,
        }
        self.event_log.append(ev)
        if len(self.event_log) > 80:
            self.event_log = self.event_log[-80:]
        return ev

    @staticmethod
    def _normalize_url(long_url: str) -> str:
        url = long_url.strip()
        if not url:
            raise ValueError("Long URL must be non-empty")
        if not (url.startswith("http://") or url.startswith("https://")):
            url = "https://" + url
        return url

    def _hash_candidate(self, payload: str, length: int) -> str:
        digest = hashlib.md5(payload.encode("utf-8")).hexdigest()
        return digest[:length]

    # ------------------------------------------------------------------
    # Write Path: POST /api/v1/data/shorten
    # ------------------------------------------------------------------
    def shorten(
        self,
        long_url: str,
        strategy: str = "base62_sequential",
        redirect_code: Optional[int] = None,
        custom_alias: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
        client_id: str = "default-client",
        bypass_rate_limit: bool = False,
        hash_length_override: Optional[int] = None,
    ) -> dict:
        """Shorten a long URL using Base62 (Sequential/Snowflake), Hash+Collision, or Custom Alias."""
        normalized_url = self._normalize_url(long_url)
        code = redirect_code if redirect_code in (301, 302) else self.default_redirect_code

        # Step 1: Rate Limiter Check
        rl_info = (
            {"allowed": True, "client_id": client_id, "bypassed": True}
            if bypass_rate_limit
            else self.rate_limiter.allow(client_id)
        )
        if not rl_info["allowed"]:
            result = {
                "ok": False,
                "status_code": 429,
                "error": f"Rate limit exceeded for '{client_id}'. Retry after {rl_info['retry_after_sec']}s.",
                "rate_limit": rl_info,
            }
            self.last_write_trace = result
            self._record_event(
                "RATE_LIMIT",
                f"429 Blocked shorten from {client_id} (0 tokens left, retry in {rl_info['retry_after_sec']}s)",
                result,
            )
            return result

        # Optional deduplication check (Book Step 3: return existing short URL if already stored)
        if self.deduplicate_long_url and not custom_alias:
            existing = self.db.get_by_long(normalized_url)
            if existing and not existing.is_expired:
                result = {
                    "ok": True,
                    "status_code": 200,
                    "deduplicated": True,
                    "record": existing.to_dict(),
                    "rate_limit": rl_info,
                    "strategy_details": {"note": "Existing mapping reused from database"},
                }
                self.last_write_trace = result
                self._record_event(
                    "SHORTEN",
                    f"Reused existing /{existing.short_url} for {normalized_url}",
                    result,
                )
                return result

        expires_at = (
            round(time.time() + int(ttl_seconds), 3)
            if ttl_seconds is not None and int(ttl_seconds) > 0
            else None
        )

        strategy_details: dict = {}
        record_id: int
        short_key: str

        if custom_alias:
            alias = custom_alias.strip()
            if not VALID_ALIAS_RE.match(alias):
                raise ValueError("Custom alias must be 2–32 chars (letters, digits, _, -)")
            if self.db.short_exists(alias):
                raise ValueError(f"Custom alias '{alias}' is already taken")
            self._hash_id_counter += 1
            record_id = self._hash_id_counter
            short_key = alias
            strategy = "custom_alias"
            strategy_details = {"alias": alias}

        elif strategy == "base62_sequential":
            while True:
                self._seq_counter += 1
                candidate_id = self._seq_counter
                candidate_key = base62_encode(candidate_id)
                if not self.db.short_exists(candidate_key):
                    record_id = candidate_id
                    short_key = candidate_key
                    break
            strategy_details = {
                "id_source": "Sequential Auto-Increment Counter",
                "base62_math": explain_base62(record_id),
            }

        elif strategy == "base62_snowflake":
            record_id = self.snowflake.next_id()
            short_key = base62_encode(record_id)
            strategy_details = {
                "id_source": "64-bit Distributed Snowflake ID",
                "snowflake": explain_snowflake_id(record_id),
                "base62_math": explain_base62(record_id),
            }

        elif strategy == "hash_collision":
            eff_len = hash_length_override or self.hash_length
            attempts: List[dict] = []
            payload = normalized_url
            attempt_num = 0
            while True:
                attempt_num += 1
                candidate = self._hash_candidate(payload, eff_len)
                bloom_says_maybe = self.bloom.might_contain(candidate)
                db_checked = False
                collided = False

                if bloom_says_maybe:
                    db_checked = True
                    collided = self.db.short_exists(candidate)

                attempts.append(
                    {
                        "attempt": attempt_num,
                        "input_payload": payload,
                        "candidate_short": candidate,
                        "bloom_might_contain": bloom_says_maybe,
                        "db_checked": db_checked,
                        "collision": collided,
                    }
                )
                if not collided:
                    short_key = candidate
                    break
                payload = payload + PREDEFINED_SALT
                if attempt_num > 12:
                    raise RuntimeError("Too many hash collisions")

            self._hash_id_counter += 1
            record_id = self._hash_id_counter
            strategy_details = {
                "hash_algorithm": "MD5 prefix",
                "hash_length": eff_len,
                "predefined_salt": PREDEFINED_SALT,
                "collision_count": sum(1 for a in attempts if a["collision"]),
                "db_lookups_saved_by_bloom": sum(1 for a in attempts if not a["db_checked"]),
                "attempts": attempts,
            }
        else:
            raise ValueError(f"Unknown strategy '{strategy}'")

        # Step 2: Persist to SQLite DB + Update Bloom Filter + Warm LRU Cache
        record = self.db.insert(
            record_id=record_id,
            short_url=short_key,
            long_url=normalized_url,
            strategy=strategy,
            redirect_code=code,
            expires_at=expires_at,
        )
        self.bloom.add(short_key)
        evicted = self.cache.put(short_key, record.to_dict(), expires_at=expires_at)

        result = {
            "ok": True,
            "status_code": 201,
            "deduplicated": False,
            "record": record.to_dict(),
            "rate_limit": rl_info,
            "strategy": strategy,
            "strategy_details": strategy_details,
            "cache_warmed": True,
            "cache_evicted": evicted,
        }
        self.last_write_trace = result

        coll_note = ""
        if strategy == "hash_collision" and strategy_details.get("collision_count", 0) > 0:
            coll_note = f" (resolved {strategy_details['collision_count']} collision!)"
        self._record_event(
            "SHORTEN",
            f"POST /shorten [{strategy}] -> /{short_key} (HTTP {code}){coll_note}",
            result,
        )
        return result

    # ------------------------------------------------------------------
    # Read Path: GET /r/{short_url} (301 vs 302 + LRU Cache -> SQLite DB)
    # ------------------------------------------------------------------
    def resolve(
        self,
        short_url: str,
        use_browser_cache: bool = False,
        source: str = "simulator",
        user_agent: str = "",
    ) -> dict:
        """Resolve short_url -> long_url following Chapter 8's cache-aside redirect flow."""
        short_key = short_url.strip().lstrip("/")
        if not short_key:
            raise ValueError("short_url must be non-empty")

        # Optional simulated Browser 301 Cache check
        if use_browser_cache and short_key in self.browser_301_cache:
            cached = self.browser_301_cache[short_key]
            self.browser_cache_hits += 1
            existing = self.db.get_by_short(short_key)
            trace = {
                "ok": True,
                "short_url": short_key,
                "long_url": cached["long_url"],
                "status_code": 301,
                "browser_cache_hit": True,
                "server_hit": False,
                "lru_cache_hit": False,
                "db_hit": False,
                "analytics_recorded": False,
                "click_count": existing.click_count if existing else 0,
                "latency_ms": 0.2,
                "explanation": (
                    "301 Moved Permanently was cached by the browser! "
                    "Browser redirected straight to the destination — 0 server load, 0 analytics click recorded."
                ),
            }
            self.last_read_trace = trace
            self._record_event(
                "REDIRECT_301_BROWSER",
                f"GET /{short_key} served by Browser 301 Cache (server bypassed, analytics NOT incremented)",
                trace,
            )
            return trace

        # Step 1: Check Cache (Redis or In-Memory LRU)
        t0 = time.perf_counter()
        cached_val = self.cache.get(short_key)
        lru_hit = cached_val is not None
        db_hit = False
        cache_evicted: Optional[str] = None
        record_dict: Optional[dict] = cached_val

        # Step 2: Cache Miss -> Query Database (PostgreSQL or SQLite)
        if not lru_hit:
            db_hit = True
            rec = self.db.get_by_short(short_key)
            if rec is None:
                trace = {
                    "ok": False,
                    "short_url": short_key,
                    "status_code": 404,
                    "browser_cache_hit": False,
                    "server_hit": True,
                    "lru_cache_hit": False,
                    "db_hit": True,
                    "error": f"Short URL '/{short_key}' not found",
                }
                self.last_read_trace = trace
                self._record_event("NOT_FOUND", f"GET /{short_key} -> 404 Not Found (Cache miss + DB miss)", trace)
                return trace

            if rec.is_expired:
                self.cache.delete(short_key)
                trace = {
                    "ok": False,
                    "short_url": short_key,
                    "status_code": 410,
                    "browser_cache_hit": False,
                    "server_hit": True,
                    "lru_cache_hit": False,
                    "db_hit": True,
                    "error": f"Short URL '/{short_key}' has expired (HTTP 410 Gone)",
                }
                self.last_read_trace = trace
                self._record_event("EXPIRED", f"GET /{short_key} -> 410 Gone (TTL expired)", trace)
                return trace

            record_dict = rec.to_dict()
            cache_evicted = self.cache.put(short_key, record_dict, expires_at=rec.expires_at)

        assert record_dict is not None
        code = int(record_dict["redirect_code"])
        new_clicks = self.db.record_click(short_key, code, source=source, user_agent=user_agent)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        # If 301, remember in simulated browser cache
        if use_browser_cache and code == 301:
            self.browser_301_cache[short_key] = {
                "long_url": record_dict["long_url"],
                "cached_at": round(time.time(), 3),
            }

        path_desc = (
            f"{self.cache.backend_name} Cache HIT"
            if lru_hit
            else f"{self.cache.backend_name} Cache MISS -> {self.db.backend_name} DB -> Cached"
        )
        trace = {
            "ok": True,
            "short_url": short_key,
            "long_url": record_dict["long_url"],
            "status_code": code,
            "browser_cache_hit": False,
            "server_hit": True,
            "lru_cache_hit": lru_hit,
            "db_hit": db_hit,
            "cache_evicted": cache_evicted,
            "analytics_recorded": True,
            "click_count": new_clicks,
            "latency_ms": elapsed_ms,
            "db_backend": self.db.backend_name,
            "cache_backend": self.cache.backend_name,
            "explanation": (
                f"{path_desc} ({elapsed_ms}ms). Returned HTTP {code} "
                f"({'Moved Permanently' if code == 301 else 'Found'}) and recorded click #{new_clicks}."
            ),
        }
        self.last_read_trace = trace
        self._record_event(
            "REDIRECT",
            f"GET /{short_key} -> HTTP {code} ({'CACHE HIT' if lru_hit else 'DB READ'}) clicks={new_clicks}",
            trace,
        )
        return trace

    def get_url_details(self, short_url: str, click_limit: int = 50) -> Optional[dict]:
        """Retrieve a URL record and its recorded click events directly from the database."""
        short_key = short_url.strip().lstrip("/")
        rec = self.db.get_by_short(short_key)
        if rec is None:
            return None
        clicks = self.db.get_clicks(short_key, limit=click_limit)
        return {
            "record": rec.to_dict(),
            "recent_clicks": clicks,
            "db_backend": self.db.backend_name,
        }

    def get_analytics(self, short_url: str, limit: int = 50) -> Optional[dict]:
        """Return analytics summary and individual click logs for a shortened URL."""
        details = self.get_url_details(short_url, click_limit=limit)
        if details is None:
            return None
        rec = details["record"]
        clicks = details["recent_clicks"]
        by_source: Dict[str, int] = {}
        for c in clicks:
            by_source[c["source"]] = by_source.get(c["source"], 0) + 1
        return {
            "short_url": rec["short_url"],
            "long_url": rec["long_url"],
            "redirect_code": rec["redirect_code"],
            "total_clicks": rec["click_count"],
            "clicks_by_source": by_source,
            "recent_clicks": clicks,
        }

    def delete_url(self, short_url: str) -> bool:
        """Delete a shortened URL from the database and evict it from caches."""
        short_key = short_url.strip().lstrip("/")
        deleted = self.db.delete_by_short(short_key)
        if deleted:
            self.cache.delete(short_key)
            self.browser_301_cache.pop(short_key, None)
            self._record_event("DELETE", f"DELETE /{short_key} removed from DB and cache", {"short_url": short_key})
        return deleted

    # ------------------------------------------------------------------
    # Configuration & Controls
    # ------------------------------------------------------------------
    def configure(
        self,
        cache_capacity: Optional[int] = None,
        default_redirect_code: Optional[int] = None,
        hash_length: Optional[int] = None,
        deduplicate_long_url: Optional[bool] = None,
        rate_limit_capacity: Optional[int] = None,
        rate_limit_refill: Optional[float] = None,
    ) -> dict:
        if cache_capacity is not None:
            self.cache.set_capacity(int(cache_capacity))
        if default_redirect_code in (301, 302):
            self.default_redirect_code = int(default_redirect_code)
        if hash_length is not None:
            self.hash_length = max(3, min(12, int(hash_length)))
        if deduplicate_long_url is not None:
            self.deduplicate_long_url = bool(deduplicate_long_url)
        if rate_limit_capacity is not None or rate_limit_refill is not None:
            self.rate_limiter.configure(
                capacity=rate_limit_capacity,
                refill_rate_per_sec=rate_limit_refill,
            )
        cfg = self.get_config()
        self._record_event(
            "CONFIG",
            f"Updated config: Cache={cfg['cache_capacity']}, Redirect={cfg['default_redirect_code']}, HashLen={cfg['hash_length']}",
            cfg,
        )
        return cfg

    def get_config(self) -> dict:
        return {
            "cache_capacity": self.cache.capacity,
            "default_redirect_code": self.default_redirect_code,
            "hash_length": self.hash_length,
            "deduplicate_long_url": self.deduplicate_long_url,
            "rate_limit_capacity": self.rate_limiter.capacity,
            "rate_limit_refill": self.rate_limiter.refill_rate,
        }

    def clear_caches(self) -> dict:
        self.cache.clear()
        self.browser_301_cache.clear()
        self._record_event("CACHE", "Cleared server LRU cache and simulated browser 301 cache", {})
        return {"cleared": True}

    def simulate_burst(self, count: int = 6, client_id: str = "burst-client-42") -> dict:
        """Fire `count` rapid shorten requests to demonstrate Token Bucket 429 protection."""
        results = []
        for i in range(max(1, min(15, count))):
            res = self.shorten(
                long_url=f"https://example.com/promo/campaign-{i + 1}",
                strategy="base62_sequential",
                client_id=client_id,
            )
            results.append(
                {
                    "request_num": i + 1,
                    "status_code": res["status_code"],
                    "ok": res["ok"],
                    "short_url": res["record"]["short_url"] if res["ok"] else None,
                    "tokens_remaining": res["rate_limit"]["tokens_remaining"],
                }
            )
        return {
            "client_id": client_id,
            "allowed": sum(1 for r in results if r["ok"]),
            "blocked": sum(1 for r in results if not r["ok"]),
            "results": results,
        }

    def reset(self, seed_examples: bool = True) -> dict:
        self.db.clear()
        self.cache.reset_stats()
        self.cache.set_capacity(8)
        self.bloom.clear()
        self.rate_limiter.reset()
        self.rate_limiter.configure(capacity=10, refill_rate_per_sec=1.0)
        self.browser_301_cache.clear()
        self.browser_cache_hits = 0
        self.default_redirect_code = 302
        self.hash_length = 7
        self.deduplicate_long_url = False
        self._seq_counter = 11156
        self._hash_id_counter = 900_000_000
        self.event_log.clear()
        self.last_write_trace = None
        self.last_read_trace = None

        if seed_examples:
            self.shorten(
                "https://en.wikipedia.org/wiki/Systems_design",
                strategy="base62_sequential",
                redirect_code=302,
                bypass_rate_limit=True,
            )
            self.shorten(
                "https://bytebytego.com/courses/system-design-interview/design-a-url-shortener",
                strategy="base62_snowflake",
                redirect_code=301,
                bypass_rate_limit=True,
            )
            self.shorten(
                "https://docs.python.org/3/library/sqlite3.html",
                strategy="hash_collision",
                redirect_code=302,
                bypass_rate_limit=True,
            )
        return self.get_state()

    # ------------------------------------------------------------------
    # Guided Chapter 8 Learning Scenarios
    # ------------------------------------------------------------------
    def run_scenario(self, name: str) -> dict:
        self.reset(seed_examples=False)

        if name == "base62_example":
            seq_res = self.shorten(
                "https://en.wikipedia.org/wiki/URL_shortening",
                strategy="base62_sequential",
                redirect_code=302,
                bypass_rate_limit=True,
            )
            snow_res = self.shorten(
                "https://github.com/mamadouMD/system-design-implementation",
                strategy="base62_snowflake",
                redirect_code=302,
                bypass_rate_limit=True,
            )
            # Leave last_write_trace pointing to the classic 11157 -> 2TX example
            self.last_write_trace = seq_res
            return {
                "scenario": "base62_example",
                "title": "Base62 Conversion: Sequential ID (11157 → 2TX) vs 64-bit Snowflake ID",
                "explanation": (
                    f"Shortened the first URL using Alex Xu's exact worked example: decimal ID 11157 "
                    f"converts in Base62 to '{seq_res['record']['short_url']}' (2×62² + 55×62¹ + 59×62⁰). "
                    f"Also created a distributed 64-bit Snowflake ID → '{snow_res['record']['short_url']}'. "
                    f"Inspect the Base62 division math below or open the Base62 & Capacity tab!"
                ),
                "focus_short": seq_res["record"]["short_url"],
                "state": self.get_state(),
            }

        if name == "hash_collision":
            target_url = "https://en.wikipedia.org/wiki/Hash_collision"
            colliding_prefix = self._hash_candidate(target_url, 7)
            # Pre-occupy the exact 7-char MD5 prefix with an existing URL to force a real collision!
            self.db.insert(
                record_id=888_888_001,
                short_url=colliding_prefix,
                long_url="https://example.com/previously-stored-url",
                strategy="hash_collision",
                redirect_code=302,
            )
            self.bloom.add(colliding_prefix)
            res = self.shorten(
                target_url,
                strategy="hash_collision",
                redirect_code=302,
                bypass_rate_limit=True,
            )
            return {
                "scenario": "hash_collision",
                "title": "Hash + Collision Resolution (with Bloom Filter Pre-Check)",
                "explanation": (
                    f"Attempt #1 hashed '{target_url}' to '{colliding_prefix}', which ALREADY existed! "
                    f"The Bloom Filter flagged a possible match → SQLite confirmed a collision → "
                    f"the service appended predefined salt '{PREDEFINED_SALT}' and re-hashed to "
                    f"'{res['record']['short_url']}' (Bloom Filter confirmed unused with 0 extra DB lookup!)."
                ),
                "focus_short": res["record"]["short_url"],
                "state": self.get_state(),
            }

        if name == "redirect_301_vs_302":
            r301 = self.shorten(
                "https://example.com/docs/permanent-guide",
                strategy="base62_sequential",
                redirect_code=301,
                bypass_rate_limit=True,
            )
            r302 = self.shorten(
                "https://example.com/campaigns/trackable-launch",
                strategy="base62_sequential",
                redirect_code=302,
                bypass_rate_limit=True,
            )
            k301 = r301["record"]["short_url"]
            k302 = r302["record"]["short_url"]
            # Simulate 4 browser visits to each with Browser Cache ON
            for _ in range(4):
                self.resolve(k301, use_browser_cache=True, source="scenario-browser")
                self.resolve(k302, use_browser_cache=True, source="scenario-browser")
            return {
                "scenario": "redirect_301_vs_302",
                "title": "HTTP 301 (Permanent) vs HTTP 302 (Temporary) Redirects",
                "explanation": (
                    f"Simulated 4 browser visits each to /{k301} (HTTP 301) and /{k302} (HTTP 302). "
                    f"Because browsers cache 301 redirects, /{k301} hit the server only 1 time (clicks=1, lowest server load), "
                    f"while /{k302} hit the server all 4 times (clicks=4, accurate analytics)!"
                ),
                "focus_short": k301,
                "state": self.get_state(),
            }

        if name == "lru_cache_eviction":
            self.configure(cache_capacity=3)
            keys = []
            for i in range(5):
                r = self.shorten(
                    f"https://example.com/article/{i + 1}",
                    strategy="base62_sequential",
                    redirect_code=302,
                    bypass_rate_limit=True,
                )
                keys.append(r["record"]["short_url"])
            # Access the newest key twice (cache hits), then fetch evicted oldest key (cache miss -> DB read -> eviction!)
            self.resolve(keys[-1], use_browser_cache=False)
            self.resolve(keys[-1], use_browser_cache=False)
            self.resolve(keys[0], use_browser_cache=False)
            return {
                "scenario": "lru_cache_eviction",
                "title": "Read-Heavy Scaling: LRU Cache Hits, Misses & Evictions",
                "explanation": (
                    f"Configured LRU Cache capacity=3 and created 5 short URLs ({', '.join(keys)}). "
                    f"Hot link /{keys[-1]} served directly from RAM (Cache HIT), while evicted cold link "
                    f"/{keys[0]} triggered a Cache MISS → SQLite lookup → re-inserted at MRU, evicting the least-recently-used key!"
                ),
                "focus_short": keys[0],
                "state": self.get_state(),
            }

        if name == "rate_limiter_burst":
            self.configure(rate_limit_capacity=4, rate_limit_refill=0.25)
            burst = self.simulate_burst(count=6, client_id="crawler-192.0.2.9")
            return {
                "scenario": "rate_limiter_burst",
                "title": "Abuse Prevention: Token Bucket Rate Limiter (HTTP 429)",
                "explanation": (
                    f"Fired 6 rapid shorten requests from '{burst['client_id']}' with bucket capacity=4. "
                    f"Requests 1–4 succeeded (201 Created), while requests 5–6 were rejected with HTTP 429 Too Many Requests. "
                    f"Inspect the live Token Bucket gauge in the Cache, DB & Bloom Filter tab!"
                ),
                "burst": burst,
                "state": self.get_state(),
            }

        raise ValueError(f"Unknown scenario '{name}'")

    # ------------------------------------------------------------------
    # Full State Snapshot for Web UI
    # ------------------------------------------------------------------
    def get_state(self) -> dict:
        urls = [r.to_dict() for r in self.db.list_all(limit=100)]
        return {
            "config": self.get_config(),
            "urls": urls,
            "cache": self.cache.to_dict(),
            "browser_301_cache": {
                "entries": list(self.browser_301_cache.keys()),
                "browser_cache_hits": self.browser_cache_hits,
            },
            "database": self.db.stats(),
            "bloom_filter": self.bloom.to_dict(),
            "rate_limiter": self.rate_limiter.to_dict(),
            "last_write_trace": self.last_write_trace,
            "last_read_trace": self.last_read_trace,
            "capacity_estimate": compute_capacity_estimate(),
            "event_log": list(reversed(self.event_log[-30:])),
        }
