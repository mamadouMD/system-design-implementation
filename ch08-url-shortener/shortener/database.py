"""Relational Database Layer for URL Mappings & Click Analytics (SQLite + PostgreSQL).

Chapter 8 — Data Model:
Schema mirrors Figure 8-2 in Alex Xu's Chapter 8:
  urls(id, short_url UNIQUE, long_url, strategy, redirect_code, created_at, expires_at, click_count)
Plus an indexed `clicks` table storing real HTTP User-Agent & timestamps for analytics.

Supports:
- PostgreSQL automatically when DATABASE_URL=postgresql://... is set (e.g., via Docker Compose)
- SQLite out-of-the-box (either persistent ./data/urls.db or :memory:) with zero external deps
"""

from __future__ import annotations

import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Protocol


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


class BaseURLDatabase(Protocol):
    backend_name: str

    def insert(
        self,
        record_id: int,
        short_url: str,
        long_url: str,
        strategy: str,
        redirect_code: int = 302,
        expires_at: Optional[float] = None,
    ) -> URLRecord: ...

    def get_by_short(self, short_url: str) -> Optional[URLRecord]: ...
    def get_by_long(self, long_url: str) -> Optional[URLRecord]: ...
    def short_exists(self, short_url: str) -> bool: ...
    def delete_by_short(self, short_url: str) -> bool: ...
    def record_click(
        self, short_url: str, redirect_code: int, source: str, user_agent: str = ""
    ) -> int: ...
    def get_clicks(self, short_url: str, limit: int = 50) -> List[dict]: ...
    def list_all(self, limit: int = 100, offset: int = 0) -> List[URLRecord]: ...
    def clear(self) -> None: ...
    def close(self) -> None: ...
    def stats(self) -> dict: ...


class URLDatabase:
    """Thread-safe SQLite database backing the URL Shortener (zero dependencies)."""

    backend_name = "SQLite"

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
                    user_agent TEXT NOT NULL DEFAULT '',
                    clicked_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_clicks_short ON clicks(short_url);
                """
            )
            # Migrate older SQLite files that lacked user_agent column
            cols = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(clicks)").fetchall()
            }
            if "user_agent" not in cols:
                self._conn.execute(
                    "ALTER TABLE clicks ADD COLUMN user_agent TEXT NOT NULL DEFAULT ''"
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

    def delete_by_short(self, short_url: str) -> bool:
        with self._lock:
            self.write_queries += 1
            cur = self._conn.execute(
                "DELETE FROM urls WHERE short_url = ?", (short_url,)
            )
            self._conn.execute(
                "DELETE FROM clicks WHERE short_url = ?", (short_url,)
            )
            self._conn.commit()
            return cur.rowcount > 0

    def record_click(
        self, short_url: str, redirect_code: int, source: str, user_agent: str = ""
    ) -> int:
        with self._lock:
            self.write_queries += 1
            now = round(time.time(), 3)
            self._conn.execute(
                "UPDATE urls SET click_count = click_count + 1 WHERE short_url = ?",
                (short_url,),
            )
            self._conn.execute(
                """
                INSERT INTO clicks (short_url, redirect_code, source, user_agent, clicked_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (short_url, redirect_code, source, user_agent[:240], now),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT click_count FROM urls WHERE short_url = ?", (short_url,)
            ).fetchone()
            return int(row["click_count"]) if row else 0

    def get_clicks(self, short_url: str, limit: int = 50) -> List[dict]:
        with self._lock:
            self.read_queries += 1
            rows = self._conn.execute(
                """
                SELECT click_id, short_url, redirect_code, source, user_agent, clicked_at
                FROM clicks
                WHERE short_url = ?
                ORDER BY clicked_at DESC, click_id DESC
                LIMIT ?
                """,
                (short_url, limit),
            ).fetchall()
            return [
                {
                    "click_id": int(r["click_id"]),
                    "short_url": str(r["short_url"]),
                    "redirect_code": int(r["redirect_code"]),
                    "source": str(r["source"]),
                    "user_agent": str(r["user_agent"]),
                    "clicked_at": float(r["clicked_at"]),
                }
                for r in rows
            ]

    def list_all(self, limit: int = 100, offset: int = 0) -> List[URLRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM urls ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
                (limit, offset),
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
                "backend": self.backend_name,
                "storage_mode": str(self.db_path) if self.db_path else "SQLite (:memory:)",
                "total_urls": total_urls,
                "total_recorded_clicks": total_clicks,
                "read_queries": self.read_queries,
                "write_queries": self.write_queries,
            }


class PostgresURLDatabase:
    """PostgreSQL backend activated via DATABASE_URL (e.g., Docker Compose Postgres 16)."""

    backend_name = "PostgreSQL"

    def __init__(self, database_url: str) -> None:
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:
            raise RuntimeError(
                "PostgreSQL support requires psycopg (`pip install psycopg[binary]`) or Docker Compose."
            ) from exc

        self._psycopg = psycopg
        self._dict_row = dict_row
        self.database_url = database_url
        self._lock = threading.RLock()
        self.read_queries = 0
        self.write_queries = 0
        self._conn = self._connect_with_retry()
        self._init_schema()

    def _connect_with_retry(self, retries: int = 15, delay: float = 1.0):
        last_err: Optional[Exception] = None
        for _ in range(retries):
            try:
                conn = self._psycopg.connect(
                    self.database_url,
                    row_factory=self._dict_row,
                    autocommit=True,
                )
                return conn
            except Exception as exc:
                last_err = exc
                time.sleep(delay)
        raise RuntimeError(f"Could not connect to PostgreSQL: {last_err}")

    def _init_schema(self) -> None:
        with self._lock:
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS urls (
                        id BIGINT PRIMARY KEY,
                        short_url VARCHAR(64) UNIQUE NOT NULL,
                        long_url TEXT NOT NULL,
                        strategy VARCHAR(32) NOT NULL,
                        redirect_code INTEGER NOT NULL DEFAULT 302,
                        created_at DOUBLE PRECISION NOT NULL,
                        expires_at DOUBLE PRECISION,
                        click_count INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE INDEX IF NOT EXISTS idx_urls_short ON urls(short_url);
                    CREATE INDEX IF NOT EXISTS idx_urls_long ON urls(long_url);

                    CREATE TABLE IF NOT EXISTS clicks (
                        click_id BIGSERIAL PRIMARY KEY,
                        short_url VARCHAR(64) NOT NULL,
                        redirect_code INTEGER NOT NULL,
                        source VARCHAR(64) NOT NULL,
                        user_agent TEXT NOT NULL DEFAULT '',
                        clicked_at DOUBLE PRECISION NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_clicks_short ON clicks(short_url);
                    """
                )

    @staticmethod
    def _row_to_record(row: dict) -> URLRecord:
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
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO urls (id, short_url, long_url, strategy, redirect_code, created_at, expires_at, click_count)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 0)
                    """,
                    (record_id, short_url, long_url, strategy, redirect_code, now, expires_at),
                )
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
            with self._conn.cursor() as cur:
                cur.execute("SELECT * FROM urls WHERE short_url = %s", (short_url,))
                row = cur.fetchone()
            return self._row_to_record(row) if row else None

    def get_by_long(self, long_url: str) -> Optional[URLRecord]:
        with self._lock:
            self.read_queries += 1
            with self._conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM urls WHERE long_url = %s ORDER BY created_at DESC LIMIT 1",
                    (long_url,),
                )
                row = cur.fetchone()
            return self._row_to_record(row) if row else None

    def short_exists(self, short_url: str) -> bool:
        return self.get_by_short(short_url) is not None

    def delete_by_short(self, short_url: str) -> bool:
        with self._lock:
            self.write_queries += 1
            with self._conn.cursor() as cur:
                cur.execute("DELETE FROM urls WHERE short_url = %s", (short_url,))
                deleted = cur.rowcount > 0
                cur.execute("DELETE FROM clicks WHERE short_url = %s", (short_url,))
            return deleted

    def record_click(
        self, short_url: str, redirect_code: int, source: str, user_agent: str = ""
    ) -> int:
        with self._lock:
            self.write_queries += 1
            now = round(time.time(), 3)
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE urls SET click_count = click_count + 1
                    WHERE short_url = %s
                    RETURNING click_count
                    """,
                    (short_url,),
                )
                row = cur.fetchone()
                cur.execute(
                    """
                    INSERT INTO clicks (short_url, redirect_code, source, user_agent, clicked_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (short_url, redirect_code, source, user_agent[:240], now),
                )
            return int(row["click_count"]) if row else 0

    def get_clicks(self, short_url: str, limit: int = 50) -> List[dict]:
        with self._lock:
            self.read_queries += 1
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT click_id, short_url, redirect_code, source, user_agent, clicked_at
                    FROM clicks
                    WHERE short_url = %s
                    ORDER BY clicked_at DESC, click_id DESC
                    LIMIT %s
                    """,
                    (short_url, limit),
                )
                rows = cur.fetchall()
            return [
                {
                    "click_id": int(r["click_id"]),
                    "short_url": str(r["short_url"]),
                    "redirect_code": int(r["redirect_code"]),
                    "source": str(r["source"]),
                    "user_agent": str(r["user_agent"]),
                    "clicked_at": float(r["clicked_at"]),
                }
                for r in rows
            ]

    def list_all(self, limit: int = 100, offset: int = 0) -> List[URLRecord]:
        with self._lock:
            with self._conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM urls ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
                    (limit, offset),
                )
                rows = cur.fetchall()
            return [self._row_to_record(r) for r in rows]

    def clear(self) -> None:
        with self._lock:
            with self._conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE urls, clicks RESTART IDENTITY")
            self.read_queries = 0
            self.write_queries = 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def stats(self) -> dict:
        with self._lock:
            with self._conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM urls")
                total_urls = int(cur.fetchone()["cnt"])
                cur.execute("SELECT COUNT(*) AS cnt FROM clicks")
                total_clicks = int(cur.fetchone()["cnt"])
            # Mask password in display string
            display_url = self.database_url.split("@")[-1] if "@" in self.database_url else self.database_url
            return {
                "backend": self.backend_name,
                "storage_mode": f"PostgreSQL ({display_url})",
                "total_urls": total_urls,
                "total_recorded_clicks": total_clicks,
                "read_queries": self.read_queries,
                "write_queries": self.write_queries,
            }


def create_database(
    database_url: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> BaseURLDatabase:
    """Create PostgreSQL backend if DATABASE_URL is provided, else SQLite."""
    if database_url and database_url.startswith(("postgres://", "postgresql://")):
        return PostgresURLDatabase(database_url)
    return URLDatabase(db_path=db_path)
