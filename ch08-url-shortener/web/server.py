"""HTTP Server, Production-Style REST API & Interactive Explorer for Chapter 8.

REST API Endpoints (Postman / curl / Real Browser Ready):
- POST   /api/v1/data/shorten              -> 201 Created (or 429 Too Many Requests / 409 Conflict)
- GET    /api/v1/<shortKey>                -> Real HTTP 301 / 302 Redirect (with Location & diagnostic headers)
- GET    /r/<shortKey>                     -> Real HTTP 301 / 302 Redirect (alias)
- GET    /api/v1/urls                      -> List all shortened URLs from DB (?limit=50&offset=0)
- GET    /api/v1/urls/<shortKey>           -> Retrieve single URL record + recent clicks from DB
- GET    /api/v1/urls/<shortKey>/analytics -> Retrieve click analytics (including real User-Agent)
- DELETE /api/v1/urls/<shortKey>           -> Delete URL from DB & evict from cache
- GET    /api/health                       -> Health + active DB/Cache backend info

Storage & Cache Backends:
- Set DATABASE_URL=postgresql://... for PostgreSQL (e.g., via `docker compose up`)
- Set REDIS_URL=redis://... for Redis cache
- Otherwise defaults to persistent SQLite (./data/urls.db) + In-Memory LRU Cache (zero dependencies!)
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from shortener import (
    URLShortenerService,
    base62_decode,
    explain_base62,
    explain_snowflake_id,
)
from shortener.service import compute_capacity_estimate

STATIC_DIR = Path(__file__).resolve().parent / "static"

RESERVED_V1_PREFIXES = {"data", "urls"}


class ShortenerAppState:
    """Thread-safe container holding the live URLShortenerService."""

    def __init__(
        self,
        db_path: Optional[Path] = None,
        database_url: Optional[str] = None,
        redis_url: Optional[str] = None,
    ) -> None:
        self.lock = threading.RLock()
        self.service = URLShortenerService(
            db_path=db_path,
            database_url=database_url,
            redis_url=redis_url,
        )
        if self.service.db.stats()["total_urls"] == 0:
            self.service.reset(seed_examples=True)


def make_handler(app_state: ShortenerAppState):
    class ShortenerHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _base_url(self) -> str:
            host = self.headers.get("Host") or "localhost:8080"
            return f"http://{host}"

        def _client_id(self, body: Dict[str, Any]) -> str:
            if body.get("client_id"):
                return str(body["client_id"])
            fwd = self.headers.get("X-Forwarded-For")
            if fwd:
                return fwd.split(",")[0].strip()
            return self.client_address[0] if self.client_address else "unknown-client"

        def _send_json(
            self,
            payload: Dict[str, Any],
            status: int = 200,
            extra_headers: Optional[Dict[str, str]] = None,
        ) -> None:
            body = json.dumps(payload, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _send_redirect(self, short_key: str) -> None:
            user_agent = self.headers.get("User-Agent", "")
            with app_state.lock:
                res = app_state.service.resolve(
                    short_key,
                    use_browser_cache=False,
                    source="http-redirect",
                    user_agent=user_agent,
                )

            if not res["ok"]:
                self._send_json(
                    {
                        "error": res.get("error", "Not found"),
                        "shortKey": short_key,
                        "statusCode": res["status_code"],
                    },
                    status=res["status_code"],
                )
                return

            code = int(res["status_code"])
            self.send_response(code)
            self.send_header("Location", res["long_url"])
            if code == 301:
                # 301 Moved Permanently: instruct browsers/CDNs to cache the redirect
                self.send_header("Cache-Control", "public, max-age=31536000")
            else:
                # 302 Found: force browsers to check server every time for click analytics
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
            self.send_header("X-Shortener-Cache", "HIT" if res["lru_cache_hit"] else "MISS")
            self.send_header("X-Shortener-DB-Backend", str(res.get("db_backend", "SQLite")))
            self.send_header("X-Shortener-Cache-Backend", str(res.get("cache_backend", "InMemory-LRU")))
            self.send_header("X-Shortener-Clicks", str(res["click_count"]))
            self.send_header("X-Shortener-Latency-Ms", str(res["latency_ms"]))
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _read_json(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length == 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def _serve_static(self, rel_path: str, head_only: bool = False) -> None:
            clean = rel_path.lstrip("/") or "index.html"
            target = (STATIC_DIR / clean).resolve()
            if not str(target).startswith(str(STATIC_DIR.resolve())) or not target.is_file():
                self.send_error(HTTPStatus.NOT_FOUND, "File not found")
                return
            mime, _ = mimetypes.guess_type(str(target))
            data = target.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if not head_only:
                self.wfile.write(data)

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.end_headers()

        def do_HEAD(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path in ("/api/health", "/api/state", "/api/v1/urls"):
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.end_headers()
                return
            self._serve_static(parsed.path, head_only=True)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            query = parse_qs(parsed.query)

            if path == "/api/health":
                with app_state.lock:
                    db_stats = app_state.service.db.stats()
                    self._send_json(
                        {
                            "status": "ok",
                            "db_backend": db_stats["backend"],
                            "storage_mode": db_stats["storage_mode"],
                            "cache_backend": app_state.service.cache.backend_name,
                            "total_urls": db_stats["total_urls"],
                            "total_recorded_clicks": db_stats["total_recorded_clicks"],
                        }
                    )
                return

            if path == "/api/state":
                with app_state.lock:
                    self._send_json(app_state.service.get_state())
                return

            # GET /api/v1/urls — retrieve all URLs from DB
            if path in ("/api/v1/urls", "/api/v1/urls/"):
                limit = max(1, min(500, int(query.get("limit", ["100"])[0])))
                offset = max(0, int(query.get("offset", ["0"])[0]))
                base = self._base_url()
                with app_state.lock:
                    svc = app_state.service
                    records = svc.db.list_all(limit=limit, offset=offset)
                    items = [
                        {
                            **r.to_dict(),
                            "shortUrl": f"{base}/api/v1/{r.short_url}",
                            "analyticsUrl": f"{base}/api/v1/urls/{r.short_url}/analytics",
                        }
                        for r in records
                    ]
                    self._send_json(
                        {
                            "db_backend": svc.db.backend_name,
                            "count": len(items),
                            "limit": limit,
                            "offset": offset,
                            "urls": items,
                        }
                    )
                return

            # GET /api/v1/urls/<shortKey>/analytics
            if path.startswith("/api/v1/urls/") and path.endswith("/analytics"):
                short_key = path[len("/api/v1/urls/") : -len("/analytics")].strip("/")
                with app_state.lock:
                    analytics = app_state.service.get_analytics(short_key)
                if analytics is None:
                    self._send_json({"error": f"Short URL '{short_key}' not found"}, status=404)
                    return
                self._send_json(analytics)
                return

            # GET /api/v1/urls/<shortKey> — single URL + recent clicks from DB
            if path.startswith("/api/v1/urls/") and len(path) > len("/api/v1/urls/"):
                short_key = path[len("/api/v1/urls/") :].strip("/")
                base = self._base_url()
                with app_state.lock:
                    details = app_state.service.get_url_details(short_key)
                if details is None:
                    self._send_json({"error": f"Short URL '{short_key}' not found"}, status=404)
                    return
                details["shortUrl"] = f"{base}/api/v1/{short_key}"
                self._send_json(details)
                return

            # Real HTTP 301/302 Redirect: GET /api/v1/<shortKey> (Book Ch. 8 exact path!)
            if path.startswith("/api/v1/"):
                remainder = path[len("/api/v1/") :].strip("/")
                if remainder and "/" not in remainder and remainder not in RESERVED_V1_PREFIXES:
                    self._send_redirect(remainder)
                    return

            # Real HTTP 301/302 Redirect: GET /r/<shortKey>
            if path.startswith("/r/") and len(path) > 3:
                short_key = path[3:].strip("/")
                self._send_redirect(short_key)
                return

            self._serve_static(path)

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path.startswith("/api/v1/urls/") and len(path) > len("/api/v1/urls/"):
                short_key = path[len("/api/v1/urls/") :].strip("/")
                with app_state.lock:
                    deleted = app_state.service.delete_url(short_key)
                if not deleted:
                    self._send_json({"error": f"Short URL '{short_key}' not found"}, status=404)
                    return
                self._send_json({"deleted": True, "shortKey": short_key})
                return

            self._send_json({"error": f"Unknown endpoint DELETE {path}"}, status=404)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
                with app_state.lock:
                    svc = app_state.service

                    # Production-style REST endpoint for Postman & external HTTP clients
                    if path == "/api/v1/data/shorten":
                        raw_code = body.get("redirectCode")
                        if raw_code is None:
                            raw_code = body.get("redirect_code")
                        raw_ttl = body.get("ttlSeconds")
                        if raw_ttl is None:
                            raw_ttl = body.get("ttl_seconds")
                        alias = (body.get("customAlias") or body.get("custom_alias") or "").strip() or None

                        res = svc.shorten(
                            long_url=str(body.get("longUrl") or body.get("long_url") or ""),
                            strategy=str(body.get("strategy") or "base62_sequential"),
                            redirect_code=int(raw_code) if raw_code not in (None, "") else None,
                            custom_alias=alias,
                            ttl_seconds=int(raw_ttl) if raw_ttl not in (None, "") else None,
                            client_id=self._client_id(body),
                        )
                        if not res["ok"]:
                            retry = str(res.get("rate_limit", {}).get("retry_after_sec", 1))
                            self._send_json(
                                {
                                    "error": res["error"],
                                    "statusCode": res["status_code"],
                                    "rateLimit": res.get("rate_limit"),
                                },
                                status=res["status_code"],
                                extra_headers={"Retry-After": retry},
                            )
                            return

                        rec = res["record"]
                        base = self._base_url()
                        short_key = rec["short_url"]
                        self._send_json(
                            {
                                "shortKey": short_key,
                                "shortUrl": f"{base}/api/v1/{short_key}",
                                "redirectAliasUrl": f"{base}/r/{short_key}",
                                "longUrl": rec["long_url"],
                                "redirectCode": rec["redirect_code"],
                                "strategy": rec["strategy"],
                                "id": rec["id"],
                                "createdAt": rec["created_at"],
                                "expiresAt": rec["expires_at"],
                                "analyticsUrl": f"{base}/api/v1/urls/{short_key}/analytics",
                                "deduplicated": res.get("deduplicated", False),
                                "dbBackend": svc.db.backend_name,
                                "cacheBackend": svc.cache.backend_name,
                                "strategyDetails": res.get("strategy_details", {}),
                            },
                            status=res["status_code"],
                        )
                        return

                    # Web Explorer UI shorten endpoint (returns full UI state snapshot)
                    if path == "/api/shorten":
                        raw_code = body.get("redirect_code")
                        raw_ttl = body.get("ttl_seconds")
                        res = svc.shorten(
                            long_url=str(body.get("longUrl") or body.get("long_url") or ""),
                            strategy=str(body.get("strategy") or "base62_sequential"),
                            redirect_code=int(raw_code) if raw_code not in (None, "") else None,
                            custom_alias=(body.get("custom_alias") or "").strip() or None,
                            ttl_seconds=int(raw_ttl) if raw_ttl not in (None, "") else None,
                            client_id=str(body.get("client_id") or "web-client"),
                        )
                        self._send_json({"result": res, "state": svc.get_state()})
                        return

                    if path == "/api/simulate/redirect":
                        res = svc.resolve(
                            short_url=str(body.get("short_url", "")),
                            use_browser_cache=bool(body.get("use_browser_cache", True)),
                            source="web-simulator",
                            user_agent=self.headers.get("User-Agent", "web-simulator"),
                        )
                        self._send_json({"result": res, "state": svc.get_state()})
                        return

                    if path == "/api/simulate/burst":
                        res = svc.simulate_burst(
                            count=int(body.get("count", 6)),
                            client_id=str(body.get("client_id") or "burst-client-42"),
                        )
                        self._send_json({"result": res, "state": svc.get_state()})
                        return

                    if path == "/api/bloom/probe":
                        key = str(body.get("key", "")).strip()
                        probe = svc.bloom.probe(key)
                        probe["actually_in_db"] = svc.db.short_exists(key) if key else False
                        self._send_json({"probe": probe})
                        return

                    if path == "/api/base62/explain":
                        if body.get("short_code"):
                            code = str(body["short_code"]).strip()
                            num = base62_decode(code)
                            exp = explain_base62(num)
                        elif body.get("generate_snowflake"):
                            num = svc.snowflake.next_id()
                            exp = explain_base62(num)
                            exp["snowflake"] = explain_snowflake_id(num)
                        else:
                            num = int(body.get("decimal", 11157))
                            exp = explain_base62(num)
                            if num >= (1 << 22):
                                exp["snowflake"] = explain_snowflake_id(num)
                        self._send_json({"result": exp})
                        return

                    if path == "/api/estimate":
                        est = compute_capacity_estimate(
                            daily_new_urls=int(body.get("daily_new_urls", 100_000_000)),
                            read_write_ratio=int(body.get("read_write_ratio", 10)),
                            retention_years=int(body.get("retention_years", 10)),
                            avg_record_bytes=int(body.get("avg_record_bytes", 100)),
                        )
                        self._send_json({"estimate": est})
                        return

                    if path == "/api/config":
                        cfg = svc.configure(
                            cache_capacity=body.get("cache_capacity"),
                            default_redirect_code=body.get("default_redirect_code"),
                            hash_length=body.get("hash_length"),
                            deduplicate_long_url=body.get("deduplicate_long_url"),
                            rate_limit_capacity=body.get("rate_limit_capacity"),
                            rate_limit_refill=body.get("rate_limit_refill"),
                        )
                        self._send_json({"config": cfg, "state": svc.get_state()})
                        return

                    if path == "/api/cache/clear":
                        res = svc.clear_caches()
                        self._send_json({"result": res, "state": svc.get_state()})
                        return

                    if path == "/api/scenario":
                        res = svc.run_scenario(str(body.get("name", "")))
                        self._send_json(res)
                        return

                    if path == "/api/reset":
                        state = svc.reset(seed_examples=True)
                        self._send_json({"state": state})
                        return

                    self._send_json({"error": f"Unknown endpoint {path}"}, status=404)
            except ValueError as exc:
                msg = str(exc)
                status = 409 if "already taken" in msg.lower() else 400
                self._send_json({"error": msg}, status=status)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)

    return ShortenerHandler


def run_server(
    host: str = "0.0.0.0",
    port: int = 8080,
    in_memory: bool = False,
    database_url: Optional[str] = None,
    redis_url: Optional[str] = None,
) -> None:
    effective_db_url = database_url or os.environ.get("DATABASE_URL")
    effective_redis_url = redis_url or os.environ.get("REDIS_URL")
    db_path = (
        None
        if (in_memory or effective_db_url)
        else Path(__file__).resolve().parent.parent / "data" / "urls.db"
    )
    app_state = ShortenerAppState(
        db_path=db_path,
        database_url=effective_db_url,
        redis_url=effective_redis_url,
    )
    server = ThreadingHTTPServer((host, port), make_handler(app_state))
    db_mode = app_state.service.db.stats()["storage_mode"]
    cache_mode = app_state.service.cache.backend_name
    print(
        f"Chapter 8 URL Shortener running on http://{host}:{port} | DB={db_mode} | Cache={cache_mode}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...", flush=True)
    finally:
        server.server_close()
        app_state.service.db.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Chapter 8 URL Shortener API & Visual Explorer")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    parser.add_argument(
        "--in-memory",
        action="store_true",
        help="Use ephemeral in-memory SQLite instead of persistent ./data/urls.db",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="PostgreSQL connection URL (overrides DATABASE_URL env var)",
    )
    parser.add_argument(
        "--redis-url",
        default=None,
        help="Redis connection URL (overrides REDIS_URL env var)",
    )
    args = parser.parse_args()
    run_server(
        host=args.host,
        port=args.port,
        in_memory=args.in_memory,
        database_url=args.database_url,
        redis_url=args.redis_url,
    )


if __name__ == "__main__":
    main()
