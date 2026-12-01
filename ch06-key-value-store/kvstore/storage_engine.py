"""Single-Node LSM-Tree Storage Engine (WAL + MemTable + SSTables + Bloom Filter).

Chapter 6 — Write Path & Read Path:
Write Path:
  1. Persist write sequentially to an append-only Commit Log (Write-Ahead Log / WAL) for durability.
  2. Insert into an in-memory sorted MemTable.
  3. When MemTable reaches `memtable_threshold` keys, flush it to disk as an immutable,
     sorted SSTable (Sorted-String Table) paired with a Bloom Filter, then rotate the WAL.

Read Path:
  1. Check MemTable in memory first (fastest).
  2. Search SSTables from newest to oldest, checking each SSTable's Bloom Filter before
     reading disk to skip SSTables that definitely do not contain the key.
  3. Reconcile versions using Vector Clocks so causal siblings are never lost.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .bloom_filter import BloomFilter
from .vector_clock import VersionedValue, reconcile_versions


@dataclass
class SSTable:
    """Immutable on-disk Sorted-String Table backed by a JSON file and Bloom Filter."""

    table_id: str
    file_path: Optional[Path]
    entries: Dict[str, List[VersionedValue]]  # Kept sorted by key
    bloom_filter: BloomFilter
    created_seq: int

    @property
    def sorted_keys(self) -> List[str]:
        return sorted(self.entries.keys())

    def get(self, key: str) -> Tuple[Optional[List[VersionedValue]], bool]:
        """Return (versions_or_none, bloom_filter_passed).

        If bloom_filter.might_contain(key) is False, disk lookup is skipped completely.
        """
        if not self.bloom_filter.might_contain(key):
            return None, False
        # In disk-backed mode, verify by reading from file if present
        if self.file_path is not None and self.file_path.exists():
            raw = json.loads(self.file_path.read_text(encoding="utf-8"))
            if key in raw:
                return [VersionedValue.from_dict(v) for v in raw[key]], True
            return None, True
        return self.entries.get(key), True

    def to_dict(self) -> dict:
        return {
            "table_id": self.table_id,
            "file_path": str(self.file_path) if self.file_path else None,
            "key_count": len(self.entries),
            "keys": self.sorted_keys,
            "entries": {
                k: [v.to_dict() for v in self.entries[k]] for k in self.sorted_keys
            },
            "bloom_filter": self.bloom_filter.to_dict(),
        }


class StorageEngine:
    """LSM-Tree inspired storage engine for a single key-value store node."""

    def __init__(
        self,
        node_id: str,
        data_dir: Optional[Path] = None,
        memtable_threshold: int = 4,
        bloom_size: int = 64,
    ) -> None:
        self.node_id = node_id
        self.memtable_threshold = max(1, memtable_threshold)
        self.bloom_size = bloom_size
        self.data_dir = Path(data_dir) if data_dir else None

        self.memtable: Dict[str, List[VersionedValue]] = {}
        self.wal_records: List[dict] = []
        self.sstables: List[SSTable] = []  # Oldest -> Newest
        self._sstable_seq = 0
        self.stats = {
            "writes": 0,
            "flushes": 0,
            "compactions": 0,
            "reads": 0,
            "memtable_hits": 0,
            "bloom_skips": 0,
            "sstable_disk_reads": 0,
        }

        if self.data_dir is not None:
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self._load_existing_state()

    @property
    def wal_path(self) -> Optional[Path]:
        return (self.data_dir / "commit.log") if self.data_dir else None

    def _load_existing_state(self) -> None:
        """Load persisted SSTables and replay Commit Log (WAL) for crash recovery."""
        assert self.data_dir is not None
        sstable_files = sorted(self.data_dir.glob("sstable_*.json"))
        for path in sstable_files:
            raw = json.loads(path.read_text(encoding="utf-8"))
            entries = {
                k: [VersionedValue.from_dict(v) for v in vs]
                for k, vs in sorted(raw.items())
            }
            seq_str = path.stem.split("_")[-1]
            seq = int(seq_str) if seq_str.isdigit() else len(self.sstables) + 1
            self._sstable_seq = max(self._sstable_seq, seq)
            bf = BloomFilter.from_keys(entries.keys(), size=self.bloom_size)
            self.sstables.append(
                SSTable(
                    table_id=path.stem,
                    file_path=path,
                    entries=entries,
                    bloom_filter=bf,
                    created_seq=seq,
                )
            )

        # Replay uncommitted WAL entries into MemTable
        if self.wal_path is not None and self.wal_path.exists():
            for line in self.wal_path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                record = json.loads(line)
                self.wal_records.append(record)
                key = record["key"]
                vv = VersionedValue.from_dict(record["version"])
                existing = self.memtable.get(key, [])
                self.memtable[key] = reconcile_versions([*existing, vv])

    def put(self, key: str, version: VersionedValue) -> dict:
        """Write path: Commit Log (WAL) -> MemTable -> conditional SSTable flush."""
        self.stats["writes"] += 1

        # Step 1: Append to Commit Log (WAL)
        wal_entry = {
            "seq": self.stats["writes"],
            "op": "PUT",
            "key": key,
            "version": version.to_dict(),
        }
        self.wal_records.append(wal_entry)
        if self.wal_path is not None:
            with self.wal_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(wal_entry) + "\n")

        # Step 2: Update in-memory MemTable (keeping non-dominated vector clock siblings)
        existing = self.memtable.get(key, [])
        self.memtable[key] = reconcile_versions([*existing, version])

        # Step 3: Flush MemTable to immutable SSTable once threshold is reached
        flushed_table_id: Optional[str] = None
        if len(self.memtable) >= self.memtable_threshold:
            flushed = self.flush()
            if flushed is not None:
                flushed_table_id = flushed.table_id

        return {
            "wal_appended": True,
            "memtable_size": len(self.memtable),
            "flushed_sstable": flushed_table_id,
        }

    def flush(self) -> Optional[SSTable]:
        """Flush current MemTable to a new immutable SSTable on disk and clear WAL."""
        if not self.memtable:
            return None

        self._sstable_seq += 1
        table_id = f"sstable_{self._sstable_seq:04d}"
        sorted_entries = {k: self.memtable[k] for k in sorted(self.memtable.keys())}
        bf = BloomFilter.from_keys(sorted_entries.keys(), size=self.bloom_size)

        file_path: Optional[Path] = None
        if self.data_dir is not None:
            file_path = self.data_dir / f"{table_id}.json"
            serialized = {
                k: [v.to_dict() for v in vs] for k, vs in sorted_entries.items()
            }
            file_path.write_text(
                json.dumps(serialized, indent=2, sort_keys=True), encoding="utf-8"
            )
            if self.wal_path is not None and self.wal_path.exists():
                self.wal_path.write_text("", encoding="utf-8")

        table = SSTable(
            table_id=table_id,
            file_path=file_path,
            entries=sorted_entries,
            bloom_filter=bf,
            created_seq=self._sstable_seq,
        )
        self.sstables.append(table)
        self.memtable.clear()
        self.wal_records.clear()
        self.stats["flushes"] += 1
        return table

    def compact(self) -> Optional[SSTable]:
        """Merge all SSTables into a single compacted SSTable, removing superseded versions."""
        if len(self.sstables) < 2:
            return None

        merged: Dict[str, List[VersionedValue]] = {}
        for table in self.sstables:
            for key, versions in table.entries.items():
                merged[key] = reconcile_versions([*merged.get(key, []), *versions])

        # Remove old SSTable files from disk
        for table in self.sstables:
            if table.file_path is not None and table.file_path.exists():
                table.file_path.unlink()

        self.sstables.clear()
        self._sstable_seq += 1
        table_id = f"sstable_{self._sstable_seq:04d}"
        sorted_entries = {k: merged[k] for k in sorted(merged.keys())}
        bf = BloomFilter.from_keys(sorted_entries.keys(), size=self.bloom_size)

        file_path: Optional[Path] = None
        if self.data_dir is not None:
            file_path = self.data_dir / f"{table_id}.json"
            serialized = {
                k: [v.to_dict() for v in vs] for k, vs in sorted_entries.items()
            }
            file_path.write_text(
                json.dumps(serialized, indent=2, sort_keys=True), encoding="utf-8"
            )

        compacted = SSTable(
            table_id=table_id,
            file_path=file_path,
            entries=sorted_entries,
            bloom_filter=bf,
            created_seq=self._sstable_seq,
        )
        self.sstables.append(compacted)
        self.stats["compactions"] += 1
        return compacted

    def get_with_trace(self, key: str) -> Tuple[List[VersionedValue], dict]:
        """Read path returning reconciled versions + a step-by-step storage read trace."""
        self.stats["reads"] += 1
        collected: List[VersionedValue] = []
        trace: dict = {
            "key": key,
            "memtable_hit": False,
            "sstables_checked": [],
            "bloom_skips": 0,
            "disk_reads": 0,
        }

        # Step 1: Check MemTable in memory
        if key in self.memtable:
            collected.extend(self.memtable[key])
            trace["memtable_hit"] = True
            self.stats["memtable_hits"] += 1

        # Step 2: Check SSTables newest -> oldest using Bloom Filter gate
        for table in reversed(self.sstables):
            versions, bloom_passed = table.get(key)
            if not bloom_passed:
                trace["bloom_skips"] += 1
                self.stats["bloom_skips"] += 1
                trace["sstables_checked"].append(
                    {
                        "table_id": table.table_id,
                        "bloom_result": "DEFINITELY_ABSENT",
                        "disk_read": False,
                        "found": False,
                    }
                )
            else:
                trace["disk_reads"] += 1
                self.stats["sstable_disk_reads"] += 1
                found = bool(versions)
                if versions:
                    collected.extend(versions)
                trace["sstables_checked"].append(
                    {
                        "table_id": table.table_id,
                        "bloom_result": "MAYBE_PRESENT",
                        "disk_read": True,
                        "found": found,
                        "false_positive": not found,
                    }
                )

        return reconcile_versions(collected), trace

    def get(self, key: str) -> List[VersionedValue]:
        versions, _ = self.get_with_trace(key)
        return versions

    def all_items(self) -> Dict[str, List[VersionedValue]]:
        """Return full merged view of all keys across SSTables and MemTable."""
        merged: Dict[str, List[VersionedValue]] = {}
        for table in self.sstables:
            for key, versions in table.entries.items():
                merged[key] = reconcile_versions([*merged.get(key, []), *versions])
        for key, versions in self.memtable.items():
            merged[key] = reconcile_versions([*merged.get(key, []), *versions])
        return dict(sorted(merged.items()))

    def to_dict(self) -> dict:
        all_data = self.all_items()
        return {
            "memtable_threshold": self.memtable_threshold,
            "memtable_size": len(self.memtable),
            "memtable": {
                k: [v.to_dict() for v in self.memtable[k]]
                for k in sorted(self.memtable.keys())
            },
            "wal_count": len(self.wal_records),
            "wal_records": self.wal_records[-20:],
            "sstable_count": len(self.sstables),
            "sstables": [t.to_dict() for t in reversed(self.sstables)],
            "total_unique_keys": len(all_data),
            "all_keys": {
                k: [v.to_dict() for v in vs] for k, vs in all_data.items()
            },
            "stats": dict(self.stats),
        }
