"""SQLite Relational Database Layer for URL Mappings & Click Analytics.

Chapter 8 — Data Model:
Schema mirrors Figure 8-2 in Alex Xu's Chapter 8:
  urls(id, short_url UNIQUE, long_url, strategy, redirect_code, created_at, expires_at, click_count)
Plus an indexed `clicks` table for analytics tracking (demonstrating 301 vs 302 visibility).
"""

from __future__ import annotations

import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional


@dataclass(frozen=True)
class URLRecord:
    id: int
    short_url: str
    long_url: str
    strategy: str
    redirect_code: int
    created_at: float
    expires_at: Optional[float]
    click_count: int

    @property
    def is_expired(self) -> bool:
        return self.expires_at is not None and time.time() > self.expires_at

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "short_url": self.short_url,
            "long_url": self.long_url,
            "strategy": self.strategy,
            "redirect_code": self.redirect_code,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "is_expired": self.is_expired,
            "click_count": self.click_count,
        }


class URLDatabase:
    """Thread-safe SQLite database backing the URL Shortener."""

    def __init__(self, db_path: Optional[Path] = None) -> None:
        self.db_path = Path(db_path) if db_path else None
        if self.db_path is not None:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        target = str(self.db_path) if self.db_path else ":memory:"
        self._conn = sqlite3.connect(target, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self.read_queries = 0
        self.write_queries = 0
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS urls (
                    id INTEGER PRIMARY KEY,
                    short_url TEXT UNIQUE NOT NULL,
                    long_url TEXT NOT NULL,
                    strategy TEXT NOT NULL,
                    redirect_code INTEGER NOT NULL DEFAULT 302,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    click_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_urls_short ON urls(short_url);
                CREATE INDEX IF NOT EXISTS idx_urls_long ON urls(long_url);

                CREATE TABLE IF NOT EXISTS clicks (
                    click_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    short_url TEXT NOT NULL,
                    redirect_code INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    clicked_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_clicks_short ON clicks(short_url);
                """
            )
            self._conn.commit()

    def _row_to_record(self, row: sqlite3.Row) -> URLRecord:
        return URLRecord(
            id=int(row["id"]),
            short_url=str(row["short_url"]),
            long_url=str(row["long_url"]),
            strategy=str(row["strategy"]),
            redirect_code=int(row["redirect_code"]),
            created_at=float(row["created_at"]),
            expires_at=float(row["expires_at"]) if row["expires_at"] is not None else None,
            click_count=int(row["click_count"]),
        )

    def insert(
        self,
        record_id: int,
        short_url: str,
        long_url: str,
        strategy: str,
        redirect_code: int = 302,
        expires_at: Optional[float] = None,
    ) -> URLRecord:
        with self._lock:
            now = round(time.time(), 3)
            self.write_queries += 1
            self._conn.execute(
                """
                INSERT INTO urls (id, short_url, long_url, strategy, redirect_code, created_at, expires_at, click_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (record_id, short_url, long_url, strategy, redirect_code, now, expires_at),
            )
            self._conn.commit()
            return URLRecord(
                id=record_id,
                short_url=short_url,
                long_url=long_url,
                strategy=strategy,
                redirect_code=redirect_code,
                created_at=now,
                expires_at=expires_at,
                click_count=0,
            )

    def get_by_short(self, short_url: str) -> Optional[URLRecord]:
        with self._lock:
            self.read_queries += 1
            row = self._conn.execute(
                "SELECT * FROM urls WHERE short_url = ?", (short_url,)
            ).fetchone()
            return self._row_to_record(row) if row else None

    def get_by_long(self, long_url: str) -> Optional[URLRecord]:
        with self._lock:
            self.read_queries += 1
            row = self._conn.execute(
                "SELECT * FROM urls WHERE long_url = ? ORDER BY created_at DESC LIMIT 1",
                (long_url,),
            ).fetchone()
            return self._row_to_record(row) if row else None

    def short_exists(self, short_url: str) -> bool:
        return self.get_by_short(short_url) is not None

    def record_click(self, short_url: str, redirect_code: int, source: str) -> int:
        with self._lock:
            self.write_queries += 1
            now = round(time.time(), 3)
            self._conn.execute(
                "UPDATE urls SET click_count = click_count + 1 WHERE short_url = ?",
                (short_url,),
            )
            self._conn.execute(
                "INSERT INTO clicks (short_url, redirect_code, source, clicked_at) VALUES (?, ?, ?, ?)",
                (short_url, redirect_code, source, now),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT click_count FROM urls WHERE short_url = ?", (short_url,)
            ).fetchone()
            return int(row["click_count"]) if row else 0

    def list_all(self, limit: int = 100) -> List[URLRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM urls ORDER BY created_at DESC, id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def clear(self) -> None:
        with self._lock:
            self._conn.executescript("DELETE FROM urls; DELETE FROM clicks;")
            self._conn.commit()
            self.read_queries = 0
            self.write_queries = 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def stats(self) -> dict:
        with self._lock:
            total_urls = int(self._conn.execute("SELECT COUNT(*) FROM urls").fetchone()[0])
            total_clicks = int(self._conn.execute("SELECT COUNT(*) FROM clicks").fetchone()[0])
            return {
                "storage_mode": str(self.db_path) if self.db_path else "SQLite (:memory:)",
                "total_urls": total_urls,
                "total_recorded_clicks": total_clicks,
                "read_queries": self.read_queries,
                "write_queries": self.write_queries,
            }
