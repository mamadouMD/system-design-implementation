# Chapter 8: Design a URL Shortener

A Python implementation, real HTTP REST API, Dockerized PostgreSQL + Redis stack, and interactive visual explorer built to conceptualize **Chapter 8 (*Design a URL Shortener*)** of Alex Xu's *System Design Interview: An Insider's Guide* (2020).

## Chapter 8 Concept-to-Code Map

| Book Section | Concept | Module | What to Look At |
| :--- | :--- | :--- | :--- |
| **Step 1: Estimation** | QPS, 10-year storage, $62^n$ length sizing ($n = 7$) | `shortener/service.py` | `compute_capacity_estimate()` |
| **Step 2: API & Redirects** | `POST /api/v1/data/shorten`, `GET /api/v1/{shortKey}`, HTTP `301` vs `302` | `web/server.py`, `shortener/service.py` | Real `301`/`302` HTTP redirects with `Location`, `Cache-Control`, and `X-Shortener-*` headers |
| **Step 3: Data Model** | Relational schema `(id, short_url, long_url)` + click analytics | `shortener/database.py`, `db/init.sql` | `PostgresURLDatabase` (PostgreSQL 16) + `URLDatabase` (SQLite) |
| **Step 3: Hash + Collision** | MD5 prefix + Bloom Filter pre-check + predefined-salt retry loop | `shortener/service.py`, `shortener/bloom_filter.py` | `strategy="hash_collision"`, `BloomFilter` |
| **Step 3: Base62 Conversion** | Base-10 ID → Base62 (`11157 → 2TX`) & 64-bit Snowflake IDs | `shortener/base62.py` | `base62_encode()`, `explain_base62()`, `SnowflakeIDGenerator` |
| **Step 3: URL Redirecting** | Cache-aside read path (Redis / LRU Cache → PostgreSQL / SQLite) | `shortener/cache.py`, `shortener/service.py` | `RedisURLCache`, `LRUCache`, `URLShortenerService.resolve()` |
| **Step 4: Wrap-Up** | Rate limiting (`429`), custom aliases, TTL expiration (`410`), analytics | `shortener/rate_limiter.py`, `shortener/service.py` | `TokenBucketRateLimiter`, `expires_at`, `clicks` table with `user_agent` |

---

## Option A: Spin Up Real PostgreSQL + Redis + API (Docker Compose)

Spins up **PostgreSQL 16** (`localhost:5432`), **Redis 7** with `allkeys-lru` eviction (`localhost:6379`), and the **URL Shortener API + Visual Explorer** (`localhost:8080`):

```bash
cd ch08-url-shortener
docker compose up --build
```

Inspect the live PostgreSQL tables directly anytime:

```bash
docker exec -it ch08-url-shortener-postgres psql -U shortener -d shortener \
  -c "SELECT id, short_url, redirect_code, click_count, long_url FROM urls;"

docker exec -it ch08-url-shortener-postgres psql -U shortener -d shortener \
  -c "SELECT click_id, short_url, redirect_code, source, user_agent FROM clicks ORDER BY click_id DESC LIMIT 10;"
```

Inspect cached keys in Redis:

```bash
docker exec -it ch08-url-shortener-redis redis-cli KEYS "urlshort:*"
```

---

## Option B: Run Locally with Persistent SQLite (Zero Dependencies)

No Docker or `pip install` needed — uses persistent SQLite (`./data/urls.db`) and in-memory LRU Cache:

```bash
cd ch08-url-shortener

# Start API + Visual Explorer (persists to ./data/urls.db automatically)
python3 -m web.server --port 8080

# Inspect the SQLite DB directly
sqlite3 data/urls.db "SELECT id, short_url, redirect_code, click_count, long_url FROM urls;"
```

*(Pass `--in-memory` if you want an ephemeral DB instead.)*

---

## Testing with Postman & Real Browser Redirects

Import the ready-made Postman collection:
- [`postman/Chapter8_URL_Shortener.postman_collection.json`](./postman/Chapter8_URL_Shortener.postman_collection.json)

### REST Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/health` | Shows active DB (`PostgreSQL`/`SQLite`) and Cache (`Redis`/`InMemory-LRU`) backend |
| `POST` | `/api/v1/data/shorten` | Shorten a URL (`201 Created`, `409 Conflict`, `429 Too Many Requests` + `Retry-After`) |
| `GET` | `/api/v1/{shortKey}` | **Real HTTP `301` / `302` redirect** with `Location`, `Cache-Control`, `X-Shortener-Cache` (`HIT`/`MISS`), `X-Shortener-Clicks` |
| `GET` | `/r/{shortKey}` | Short alias for the same real `301` / `302` redirect |
| `GET` | `/api/v1/urls` | List all stored URLs from the database (`?limit=50&offset=0`) |
| `GET` | `/api/v1/urls/{shortKey}` | Retrieve a single URL record + recent clicks from the database |
| `GET` | `/api/v1/urls/{shortKey}/analytics` | Retrieve click analytics including real HTTP `User-Agent` strings |
| `DELETE` | `/api/v1/urls/{shortKey}` | Delete a URL from DB and evict it from cache |

### Quick `curl` Walkthrough

```bash
# 1. Shorten a URL with HTTP 302 (returns 201 Created)
curl -i -X POST http://localhost:8080/api/v1/data/shorten \
  -H "Content-Type: application/json" \
  -d '{"longUrl":"https://en.wikipedia.org/wiki/Systems_design","strategy":"base62_sequential","redirectCode":302}'

# 2. Inspect raw 302 redirect & X-Shortener-Cache header (without following)
curl -i http://localhost:8080/api/v1/2TX

# 3. Retrieve all stored URLs from the DB
curl -s http://localhost:8080/api/v1/urls | jq

# 4. Retrieve click analytics (shows User-Agent: curl/... or PostmanRuntime/...)
curl -s http://localhost:8080/api/v1/urls/2TX/analytics | jq
```

### Observing Real Browser `301` Caching vs `302` Re-Checks

1. Create a **301** link (e.g., `customAlias: "perm-guide"`, `redirectCode: 301`) and a **302** link (e.g., `customAlias: "temp-guide"`, `redirectCode: 302`) via Postman.
2. Open Chrome/Edge/Safari DevTools → **Network** tab (ensure **Disable cache** is **unchecked**).
3. Visit `http://localhost:8080/api/v1/perm-guide` twice:
   - First visit: `301 Moved Permanently` from server (`X-Shortener-Clicks: 1`).
   - Second visit: `301 Moved Permanently (from disk cache)` — server is **not** hit, analytics stays `1`!
4. Visit `http://localhost:8080/api/v1/temp-guide` twice:
   - Every visit hits the server (`302 Found`, `Cache-Control: no-store`) and analytics increments to `2`!

---

## Tests & CLI Walkthrough

```bash
# Run unit & HTTP API integration tests
python3 -m unittest discover -s tests -v

# Run interactive terminal walkthrough
python3 cli_demo.py --auto
```
