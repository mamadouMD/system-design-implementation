# Chapter 8: Design a URL Shortener

A zero-dependency Python implementation and interactive visual explorer built to conceptualize **Chapter 8 (*Design a URL Shortener*)** of Alex Xu's *System Design Interview: An Insider's Guide* (2020).

## Chapter 8 Concept-to-Code Map

| Book Section | Concept | Module | What to Look At |
| :--- | :--- | :--- | :--- |
| **Step 1: Estimation** | QPS, 10-year storage, $62^n$ length sizing ($n = 7$) | `shortener/service.py` | `compute_capacity_estimate()` |
| **Step 2: API & Redirects** | `POST /api/v1/data/shorten`, `GET /r/{shortUrl}`, HTTP `301` vs `302` | `web/server.py`, `shortener/service.py` | Real `301`/`302` redirect handler & simulated browser 301 cache |
| **Step 3: Data Model** | Relational schema `(id, short_url, long_url)` + click analytics | `shortener/database.py` | `URLDatabase` (SQLite with indexes on `short_url` & `long_url`) |
| **Step 3: Hash + Collision** | MD5 prefix + Bloom Filter pre-check + predefined-salt retry loop | `shortener/service.py`, `shortener/bloom_filter.py` | `strategy="hash_collision"`, `BloomFilter` |
| **Step 3: Base62 Conversion** | Base-10 ID → Base62 (`11157 → 2TX`) & 64-bit Snowflake IDs | `shortener/base62.py` | `base62_encode()`, `explain_base62()`, `SnowflakeIDGenerator` |
| **Step 3: URL Redirecting** | Cache-aside read path (LRU Cache → SQLite DB) | `shortener/cache.py`, `shortener/service.py` | `LRUCache`, `URLShortenerService.resolve()` |
| **Step 4: Wrap-Up** | Rate limiting (`429`), custom aliases, TTL expiration (`410`), analytics | `shortener/rate_limiter.py`, `shortener/service.py` | `TokenBucketRateLimiter`, `expires_at`, `clicks` table |

## Running the Project

Requires only **Python 3.10+** (no `pip install` needed):

```bash
# 1. Run unit & integration tests
python3 -m unittest discover -s tests -v

# 2. Run the interactive CLI walkthrough (or pass --auto)
python3 cli_demo.py
python3 cli_demo.py --auto

# 3. Launch the interactive visual web explorer (http://localhost:8080)
python3 -m web.server --port 8080
# Optional: pass --persist to store SQLite data under ./data/urls.db
```

## Guided Labs in the Visual Explorer

1. **Base62 (`11157 → 2TX`) & Snowflake**: Recreates Alex Xu's exact worked division example alongside a live 64-bit Snowflake unique ID breakdown.
2. **Hash + Collision & Bloom Filter**: Forces a real prefix collision, shows the Bloom Filter positive + SQLite check, appends the predefined salt, and resolves cleanly on retry #2.
3. **HTTP 301 vs 302 Redirects**: Simulates 4 browser visits to both a `301` and a `302` link — demonstrating how `301` saves server load (1 hit) while `302` preserves full click analytics (4 hits).
4. **LRU Cache Hits & Evictions**: Tightens cache capacity to `3` and shows MRU retention vs. LRU eviction + cache hit/miss telemetry.
5. **Rate Limiter (`429`)**: Fires a 6-request burst against a 4-token bucket to trigger `HTTP 429 Too Many Requests`.
