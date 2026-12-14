"""Warehouse sink. SQLite stands in for a real warehouse behind a small interface."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .transform import DriftEvent, Result

SQL_TYPES = {
    "string": "TEXT",
    "timestamp": "TEXT",
    "integer": "INTEGER",
    "float": "REAL",
    "boolean": "INTEGER",
}
SYSTEM_DDL = {
    "event_id": "TEXT PRIMARY KEY",
    "schema_version": "INTEGER",
    "event_date": "TEXT",
    "ingested_at": "TEXT",
    "site": "TEXT",
    "device_model": "TEXT",
    "extra": "TEXT",
    "quality_flags": "TEXT",
    "source_topic": "TEXT",
    "source_partition": "INTEGER",
    "source_offset": "INTEGER",
}


class SQLiteWarehouse:
    def __init__(self, path: str | Path) -> None:
        self._db = sqlite3.connect(path)
        columns = ", ".join(f'"{n}" {t}' for n, t in SYSTEM_DDL.items())
        with self._db:
            self._db.executescript(f"""
                CREATE TABLE IF NOT EXISTS readings ({columns});
                CREATE TABLE IF NOT EXISTS dead_letter (
                    topic TEXT, partition INTEGER, "offset" INTEGER,
                    payload BLOB, error TEXT, failed_at TEXT,
                    PRIMARY KEY (topic, partition, "offset"));
                CREATE TABLE IF NOT EXISTS schema_events (
                    kind TEXT, field TEXT, version INTEGER, detail TEXT,
                    first_seen TEXT,
                    PRIMARY KEY (kind, field, version, detail));
                """)

    def ensure_columns(self, columns: Mapping[str, str]) -> None:
        """Additive evolution only: add missing columns, never drop or rewrite."""
        existing = {row[1] for row in self._db.execute("PRAGMA table_info(readings)")}
        with self._db:
            for name, kind in columns.items():
                if name not in existing:  # names are validated by the registry
                    self._db.execute(
                        f'ALTER TABLE readings ADD COLUMN "{name}" {SQL_TYPES[kind]}'
                    )

    def write_batch(self, results: Sequence[Result]) -> list[DriftEvent]:
        """Atomically store a micro-batch. Returns drift never seen before."""
        now = datetime.now(UTC).isoformat(timespec="seconds")
        with self._db:
            self._insert_readings(r.record for r in results if r.record)
            self._db.executemany(
                "INSERT OR IGNORE INTO dead_letter VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (
                        r.message.topic,
                        r.message.partition,
                        r.message.offset,
                        r.message.value,
                        r.error,
                        now,
                    )
                    for r in results
                    if r.error
                ],
            )
            new_events = []
            for event in dict.fromkeys(e for r in results for e in r.drift):
                cursor = self._db.execute(
                    "INSERT OR IGNORE INTO schema_events VALUES (?, ?, ?, ?, ?)",
                    (event.kind, event.field, event.version, event.detail, now),
                )
                if cursor.rowcount:
                    new_events.append(event)
        return new_events

    def dead_letters(self) -> list[tuple[str, int, int, bytes]]:
        return self._db.execute(
            'SELECT topic, partition, "offset", payload FROM dead_letter'
        ).fetchall()

    def recover(self, results: Sequence[Result]) -> None:
        """Move successfully re-processed dead letters into `readings`, atomically."""
        with self._db:
            self._insert_readings(r.record for r in results)
            self._db.executemany(
                "DELETE FROM dead_letter "
                'WHERE topic = ? AND partition = ? AND "offset" = ?',
                [
                    (r.message.topic, r.message.partition, r.message.offset)
                    for r in results
                ],
            )

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        return self._db.execute(sql).fetchall()

    def close(self) -> None:
        self._db.close()

    def _insert_readings(self, records: Iterable[dict[str, Any]]) -> None:
        # Records of different schema versions have different columns.
        grouped: dict[tuple[str, ...], list[tuple[Any, ...]]] = {}
        for record in records:
            grouped.setdefault(tuple(record), []).append(tuple(record.values()))
        for names, rows in grouped.items():
            columns = ", ".join(f'"{n}"' for n in names)
            marks = ", ".join("?" * len(names))
            self._db.executemany(
                f"INSERT INTO readings ({columns}) VALUES ({marks}) "
                "ON CONFLICT (event_id) DO NOTHING",
                rows,
            )
