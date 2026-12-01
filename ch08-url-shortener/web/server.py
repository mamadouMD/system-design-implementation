"""Zero-dependency HTTP Server & REST API for Chapter 8: Design a URL Shortener.

Includes:
- Real HTTP 301 / 302 redirect endpoint: GET /r/<short_key>
- Chapter 8 REST shorten API: POST /api/v1/data/shorten
- Interactive Visual Explorer UI and lab endpoints

Run with:
    python3 -m web.server --port 8080
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict
from urllib.parse import urlparse

from shortener import URLShortenerService, base62_decode, explain_base62, explain_snowflake_id
from shortener.service import compute_capacity_estimate

STATIC_DIR = Path(__file__).resolve().parent / "static"


class ShortenerAppState:
    """Thread-safe container holding the live URLShortenerService."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.lock = threading.RLock()
        self.service = URLShortenerService(db_path=db_path)
        if self.service.db.stats()["total_urls"] == 0:
            self.service.reset(seed_examples=True)


def make_handler(app_state: ShortenerAppState):
    class ShortenerHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _send_json(self, payload: Dict[str, Any], status: int = 200) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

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

        def do_HEAD(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path in ("/api/health", "/api/state"):
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.end_headers()
                return
            self._serve_static(parsed.path, head_only=True)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/api/health":
                self._send_json({"status": "ok"})
                return

            if path == "/api/state":
                with app_state.lock:
                    self._send_json(app_state.service.get_state())
                return

            # Live HTTP 301 / 302 redirect endpoint!
            if path.startswith("/r/") and len(path) > 3:
                short_key = path[3:].strip("/")
                with app_state.lock:
                    res = app_state.service.resolve(
                        short_key, use_browser_cache=False, source="http-redirect"
                    )
                if not res["ok"]:
                    self._send_json(res, status=res["status_code"])
                    return
                self.send_response(res["status_code"])
                self.send_header("Location", res["long_url"])
                if res["status_code"] == 301:
                    self.send_header("Cache-Control", "public, max-age=3600")
                else:
                    self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return

            self._serve_static(path)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
                with app_state.lock:
                    svc = app_state.service

                    if path in ("/api/v1/data/shorten", "/api/shorten"):
                        res = svc.shorten(
                            long_url=str(body.get("longUrl") or body.get("long_url") or ""),
                            strategy=str(body.get("strategy") or "base62_sequential"),
                            redirect_code=(
                                int(body["redirect_code"])
                                if body.get("redirect_code") is not None
                                else None
                            ),
                            custom_alias=(body.get("custom_alias") or "").strip() or None,
                            ttl_seconds=(
                                int(body["ttl_seconds"])
                                if body.get("ttl_seconds") not in (None, "")
                                else None
                            ),
                            client_id=str(body.get("client_id") or "web-client"),
                        )
                        status = res.get("status_code", 200)
                        if status == 201:
                            status = 200
                        self._send_json({"result": res, "state": svc.get_state()}, status=200)
                        return

                    if path == "/api/simulate/redirect":
                        res = svc.resolve(
                            short_url=str(body.get("short_url", "")),
                            use_browser_cache=bool(body.get("use_browser_cache", True)),
                            source="web-simulator",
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
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)

    return ShortenerHandler


def run_server(host: str = "0.0.0.0", port: int = 8080, persist: bool = False) -> None:
    db_path = Path(__file__).resolve().parent.parent / "data" / "urls.db" if persist else None
    app_state = ShortenerAppState(db_path=db_path)
    server = ThreadingHTTPServer((host, port), make_handler(app_state))
    print(f"Chapter 8 URL Shortener Visual Explorer running on http://{host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...", flush=True)
    finally:
        server.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Chapter 8 URL Shortener Visual Explorer")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--persist",
        action="store_true",
        help="Persist SQLite URL mappings & analytics under ./data/urls.db",
    )
    args = parser.parse_args()
    run_server(host=args.host, port=args.port, persist=args.persist)


if __name__ == "__main__":
    main()
