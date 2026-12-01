"""Zero-dependency HTTP Server & REST API for the Chapter 6 Visual KV Explorer.

Run with:
    python3 -m web.server --port 8060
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

from kvstore import DistributedKVCluster

STATIC_DIR = Path(__file__).resolve().parent / "static"


class KVExplorerState:
    """Thread-safe holder for the live DistributedKVCluster instance."""

    def __init__(self, data_root: Path | None = None) -> None:
        self.lock = threading.RLock()
        self.cluster = DistributedKVCluster(
            node_ids=[f"S{i}" for i in range(6)],
            n=3,
            w=2,
            r=2,
            virtual_nodes=3,
            sloppy_quorum=True,
            memtable_threshold=4,
            data_root=data_root,
        )
        # Seed a few clean initial keys so the ring & storage engine are immediately interesting
        self.cluster.put("user:ada", "Ada Lovelace")
        self.cluster.put("user:grace", "Grace Hopper")
        self.cluster.put("config:theme", "light-paper")


def make_handler(app_state: KVExplorerState):
    class ExplorerHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            # Keep server stdout concise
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
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def _serve_static(self, rel_path: str) -> None:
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
            self.wfile.write(data)

        def do_HEAD(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path in ("/api/health", "/api/state"):
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.end_headers()
                return
            clean = parsed.path.lstrip("/") or "index.html"
            target = (STATIC_DIR / clean).resolve()
            if not str(target).startswith(str(STATIC_DIR.resolve())) or not target.is_file():
                self.send_error(HTTPStatus.NOT_FOUND, "File not found")
                return
            mime, _ = mimetypes.guess_type(str(target))
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
            self.send_header("Content-Length", str(target.stat().st_size))
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/api/state":
                with app_state.lock:
                    self._send_json(app_state.cluster.get_state())
                return
            if parsed.path == "/api/health":
                self._send_json({"status": "ok"})
                return
            self._serve_static(parsed.path)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
                with app_state.lock:
                    c = app_state.cluster

                    if path == "/api/put":
                        res = c.put(
                            key=str(body.get("key", "")),
                            value=str(body.get("value", "")),
                            coordinator_id=body.get("coordinator_id") or None,
                        )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/get":
                        res = c.get(
                            key=str(body.get("key", "")),
                            coordinator_id=body.get("coordinator_id") or None,
                            read_repair=bool(body.get("read_repair", True)),
                        )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/resolve":
                        res = c.resolve_conflict(
                            key=str(body.get("key", "")),
                            resolved_value=str(body.get("value", "")),
                            merged_clock=body.get("merged_clock") or {},
                            coordinator_id=body.get("coordinator_id") or None,
                        )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/config":
                        cfg = c.configure(
                            n=body.get("n"),
                            w=body.get("w"),
                            r=body.get("r"),
                            sloppy_quorum=body.get("sloppy_quorum"),
                            memtable_threshold=body.get("memtable_threshold"),
                        )
                        self._send_json({"config": cfg, "state": c.get_state()})
                        return

                    if path == "/api/node/toggle":
                        nid = str(body.get("node_id", ""))
                        if nid not in c.nodes:
                            raise ValueError(f"Unknown node '{nid}'")
                        if c.nodes[nid].is_up:
                            res = c.stop_node(nid)
                        else:
                            res = c.start_node(nid)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/node/add":
                        nid = str(body.get("node_id", "")).strip()
                        if not nid:
                            # Auto-name next S#
                            idx = 0
                            while f"S{idx}" in c.nodes:
                                idx += 1
                            nid = f"S{idx}"
                        res = c.add_node(nid)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/node/remove":
                        nid = str(body.get("node_id", ""))
                        res = c.remove_node(nid)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/node/flush":
                        nid = str(body.get("node_id", ""))
                        res = c.flush_node(nid)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/node/compact":
                        nid = str(body.get("node_id", ""))
                        res = c.compact_node(nid)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/bloom/probe":
                        nid = str(body.get("node_id", ""))
                        key = str(body.get("key", ""))
                        if nid not in c.nodes:
                            raise ValueError(f"Unknown node '{nid}'")
                        node = c.nodes[nid]
                        probes = []
                        for tbl in reversed(node.storage.sstables):
                            probes.append(
                                {
                                    "table_id": tbl.table_id,
                                    "positions": tbl.bloom_filter.bit_positions(key),
                                    "might_contain": tbl.bloom_filter.might_contain(key),
                                    "actually_contains": key in tbl.entries,
                                }
                            )
                        self._send_json({"node_id": nid, "key": key, "probes": probes})
                        return

                    if path == "/api/partition":
                        if body.get("heal"):
                            res = c.heal_partition()
                        else:
                            res = c.set_partition(
                                group_a=list(body.get("group_a", [])),
                                group_b=list(body.get("group_b", [])),
                            )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/gossip/step":
                        rounds = int(body.get("rounds", 1))
                        res = c.gossip_step(rounds=rounds)
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/merkle/compare":
                        res = c.merkle_compare(
                            node_a=str(body.get("node_a", "")),
                            node_b=str(body.get("node_b", "")),
                        )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/merkle/sync":
                        res = c.anti_entropy_sync(
                            node_a=str(body.get("node_a", "")),
                            node_b=str(body.get("node_b", "")),
                        )
                        self._send_json({"result": res, "state": c.get_state()})
                        return

                    if path == "/api/scenario":
                        res = c.run_scenario(str(body.get("name", "")))
                        self._send_json(res)
                        return

                    if path == "/api/reset":
                        state = c.reset()
                        # Re-seed starter keys
                        c.put("user:ada", "Ada Lovelace")
                        c.put("user:grace", "Grace Hopper")
                        c.put("config:theme", "light-paper")
                        self._send_json({"state": c.get_state()})
                        return

                    self._send_json({"error": f"Unknown endpoint {path}"}, status=404)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)

    return ExplorerHandler


def run_server(host: str = "0.0.0.0", port: int = 8060, persist: bool = False) -> None:
    data_root = Path(__file__).resolve().parent.parent / "data" if persist else None
    app_state = KVExplorerState(data_root=data_root)
    server = ThreadingHTTPServer((host, port), make_handler(app_state))
    print(f"Chapter 6 KV Store Visual Explorer running on http://{host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...", flush=True)
    finally:
        server.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Chapter 6 Distributed KV Store Web Explorer")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8060)
    parser.add_argument(
        "--persist",
        action="store_true",
        help="Persist WAL and SSTable JSON files under ./data/",
    )
    args = parser.parse_args()
    run_server(host=args.host, port=args.port, persist=args.persist)


if __name__ == "__main__":
    main()
