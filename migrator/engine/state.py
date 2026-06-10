"""Durable engine state: staging, canonical store, migration ledger,
ID remap table, quarantine, deferred-reference patches, run watermarks,
and the dropped-field log. Everything lives in one SQLite database so
any pipeline stage can be re-run independently and a killed process can
resume exactly where it left off.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone

from ..canonical.model import CanonicalRecord, Ref

_SCHEMA = """
CREATE TABLE IF NOT EXISTS staging_raw (
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    run_id TEXT NOT NULL,
    extracted_at TEXT NOT NULL,
    PRIMARY KEY (source_type, source_id)
);
CREATE TABLE IF NOT EXISTS canonical (
    entity_type TEXT NOT NULL,
    source_key TEXT NOT NULL,
    fields TEXT NOT NULL,
    refs TEXT NOT NULL,
    flags TEXT NOT NULL,
    status TEXT NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (entity_type, source_key)
);
CREATE TABLE IF NOT EXISTS quarantine (
    entity_type TEXT NOT NULL,
    source_key TEXT NOT NULL,
    reason TEXT NOT NULL,
    detail TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (entity_type, source_key)
);
CREATE TABLE IF NOT EXISTS ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    object_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    op TEXT NOT NULL,
    target_id TEXT,
    status TEXT NOT NULL,
    error TEXT,
    attempted_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ledger_key ON ledger (object_type, source_id);
CREATE TABLE IF NOT EXISTS remap (
    entity_type TEXT NOT NULL,
    source_key TEXT NOT NULL,
    target_id TEXT NOT NULL,
    PRIMARY KEY (entity_type, source_key)
);
CREATE INDEX IF NOT EXISTS idx_remap_target ON remap (entity_type, target_id);
CREATE TABLE IF NOT EXISTS patches (
    entity_type TEXT NOT NULL,
    source_key TEXT NOT NULL,
    field TEXT NOT NULL,
    ref_key TEXT,
    status TEXT NOT NULL,
    error TEXT,
    PRIMARY KEY (entity_type, source_key, field)
);
CREATE TABLE IF NOT EXISTS dropped_fields (
    entity_type TEXT NOT NULL,
    source_key TEXT NOT NULL,
    field TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (entity_type, source_key, field)
);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    watermark INTEGER
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class EngineState:
    def __init__(self, db_path):
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def commit(self):
        self._conn.commit()

    # -- staging --

    def stage_raw(self, source_type, source_id, payload: dict, run_id):
        self._conn.execute(
            "INSERT OR REPLACE INTO staging_raw (source_type, source_id, payload, run_id, extracted_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (source_type, str(source_id), json.dumps(payload), run_id, _now()),
        )

    def staged_rows(self, scope=None):
        """Yield (source_type, source_id, payload); all rows, or just ``scope``."""
        rows = self._conn.execute(
            "SELECT source_type, source_id, payload FROM staging_raw"
            " ORDER BY source_type, CAST(source_id AS INTEGER), source_id"
        )
        for row in rows:
            key = (row["source_type"], row["source_id"])
            if scope is not None and key not in scope:
                continue
            yield row["source_type"], row["source_id"], json.loads(row["payload"])

    def staged_counts(self) -> dict:
        rows = self._conn.execute(
            "SELECT source_type, COUNT(*) AS n FROM staging_raw GROUP BY source_type"
        )
        return {r["source_type"]: r["n"] for r in rows}

    def staged_keys(self) -> set:
        rows = self._conn.execute("SELECT source_type, source_id FROM staging_raw")
        return {(r["source_type"], r["source_id"]) for r in rows}

    # -- canonical --

    def upsert_canonical(self, record: CanonicalRecord, status: str, run_id: str):
        refs = {
            name: (None if ref is None else [ref.entity_type, ref.source_key])
            for name, ref in record.refs.items()
        }
        self._conn.execute(
            "INSERT OR REPLACE INTO canonical (entity_type, source_key, fields, refs, flags, status, run_id)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (record.entity_type, record.source_key, json.dumps(record.fields),
             json.dumps(refs), json.dumps(record.flags), status, run_id),
        )

    def set_canonical_status(self, entity_type, source_key, status):
        self._conn.execute(
            "UPDATE canonical SET status=? WHERE entity_type=? AND source_key=?",
            (status, entity_type, source_key),
        )

    def get_canonical(self, entity_type, source_key) -> CanonicalRecord | None:
        row = self._conn.execute(
            "SELECT * FROM canonical WHERE entity_type=? AND source_key=?",
            (entity_type, source_key),
        ).fetchone()
        return self._to_record(row) if row else None

    def canonical_records(self, entity_type=None, status=None, scope=None, ordered=False):
        """Yield CanonicalRecord rows, optionally filtered."""
        sql = "SELECT * FROM canonical WHERE 1=1"
        params = []
        if entity_type is not None:
            sql += " AND entity_type=?"
            params.append(entity_type)
        if status is not None:
            sql += " AND status=?"
            params.append(status)
        if ordered:
            sql += " ORDER BY entity_type, CAST(source_key AS INTEGER), source_key"
        for row in self._conn.execute(sql, params):
            if scope is not None and (row["entity_type"], row["source_key"]) not in scope:
                continue
            yield self._to_record(row)

    def canonical_keys(self, status=None) -> set:
        sql = "SELECT entity_type, source_key FROM canonical"
        params = []
        if status is not None:
            sql += " WHERE status=?"
            params.append(status)
        return {(r["entity_type"], r["source_key"]) for r in self._conn.execute(sql, params)}

    def canonical_counts(self) -> dict:
        rows = self._conn.execute(
            "SELECT status, entity_type, COUNT(*) AS n FROM canonical GROUP BY status, entity_type"
        )
        out: dict = {}
        for r in rows:
            out.setdefault(r["status"], {})[r["entity_type"]] = r["n"]
        return out

    @staticmethod
    def _to_record(row) -> CanonicalRecord:
        refs = {
            name: (None if pair is None else Ref(pair[0], pair[1]))
            for name, pair in json.loads(row["refs"]).items()
        }
        return CanonicalRecord(
            entity_type=row["entity_type"],
            source_key=row["source_key"],
            fields=json.loads(row["fields"]),
            refs=refs,
            flags=json.loads(row["flags"]),
        )

    # -- quarantine --

    def quarantine_put(self, entity_type, source_key, reason, detail: dict):
        self._conn.execute(
            "INSERT OR REPLACE INTO quarantine (entity_type, source_key, reason, detail, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (entity_type, source_key, reason, json.dumps(detail), _now()),
        )

    def quarantine_clear(self, entity_type, source_key):
        self._conn.execute(
            "DELETE FROM quarantine WHERE entity_type=? AND source_key=?",
            (entity_type, source_key),
        )

    def quarantine_rows(self) -> list[dict]:
        rows = self._conn.execute(
            "SELECT * FROM quarantine ORDER BY entity_type, CAST(source_key AS INTEGER), source_key"
        )
        return [
            {
                "entity_type": r["entity_type"],
                "source_key": r["source_key"],
                "reason": r["reason"],
                "detail": json.loads(r["detail"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    # -- remap --

    def remap_put(self, entity_type, source_key, target_id):
        self._conn.execute(
            "INSERT OR REPLACE INTO remap (entity_type, source_key, target_id) VALUES (?, ?, ?)",
            (entity_type, source_key, target_id),
        )

    def remap_get(self, entity_type, source_key) -> str | None:
        row = self._conn.execute(
            "SELECT target_id FROM remap WHERE entity_type=? AND source_key=?",
            (entity_type, source_key),
        ).fetchone()
        return row["target_id"] if row else None

    def remap_all(self) -> dict:
        rows = self._conn.execute("SELECT entity_type, source_key, target_id FROM remap")
        return {(r["entity_type"], r["source_key"]): r["target_id"] for r in rows}

    def remap_source_for(self, entity_type, target_id) -> str | None:
        row = self._conn.execute(
            "SELECT source_key FROM remap WHERE entity_type=? AND target_id=? LIMIT 1",
            (entity_type, target_id),
        ).fetchone()
        return row["source_key"] if row else None

    # -- ledger --

    def ledger_append(self, run_id, object_type, source_id, op, target_id, status, error):
        self._conn.execute(
            "INSERT INTO ledger (run_id, object_type, source_id, op, target_id, status, error, attempted_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (run_id, object_type, source_id, op, target_id, status, error, _now()),
        )

    def ledger_latest(self, object_type, source_id) -> dict | None:
        row = self._conn.execute(
            "SELECT * FROM ledger WHERE object_type=? AND source_id=? ORDER BY id DESC LIMIT 1",
            (object_type, source_id),
        ).fetchone()
        return dict(row) if row else None

    def ledger_has_succeeded(self, object_type, source_id) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM ledger WHERE object_type=? AND source_id=? AND status='succeeded' LIMIT 1",
            (object_type, source_id),
        ).fetchone()
        return row is not None

    def ledger_latest_all(self) -> dict:
        """Latest ledger row per (object_type, source_id)."""
        rows = self._conn.execute(
            "SELECT l.* FROM ledger l JOIN ("
            " SELECT object_type, source_id, MAX(id) AS max_id FROM ledger"
            " GROUP BY object_type, source_id) m ON l.id = m.max_id"
        )
        return {(r["object_type"], r["source_id"]): dict(r) for r in rows}

    def ledger_count(self) -> int:
        return self._conn.execute("SELECT COUNT(*) FROM ledger").fetchone()[0]

    # -- deferred-reference patches --

    def patch_put(self, entity_type, source_key, field, ref_key):
        """Plan a deferred-ref patch; idempotent. A row already done with
        the same ref stays done; a changed ref resets it to pending."""
        row = self._conn.execute(
            "SELECT ref_key, status FROM patches WHERE entity_type=? AND source_key=? AND field=?",
            (entity_type, source_key, field),
        ).fetchone()
        if row is None:
            if ref_key is None:
                return
            self._conn.execute(
                "INSERT INTO patches (entity_type, source_key, field, ref_key, status) VALUES (?, ?, ?, ?, 'pending')",
                (entity_type, source_key, field, ref_key),
            )
        elif row["ref_key"] != ref_key:
            self._conn.execute(
                "UPDATE patches SET ref_key=?, status='pending', error=NULL"
                " WHERE entity_type=? AND source_key=? AND field=?",
                (ref_key, entity_type, source_key, field),
            )

    def patch_rows(self, status=None) -> list[dict]:
        sql = "SELECT * FROM patches"
        params = []
        if status is not None:
            sql += " WHERE status=?"
            params.append(status)
        sql += " ORDER BY entity_type, CAST(source_key AS INTEGER), source_key"
        return [dict(r) for r in self._conn.execute(sql, params)]

    def patch_mark(self, entity_type, source_key, field, status, error=None):
        self._conn.execute(
            "UPDATE patches SET status=?, error=? WHERE entity_type=? AND source_key=? AND field=?",
            (status, error, entity_type, source_key, field),
        )

    # -- dropped fields --

    def dropped_put(self, entity_type, source_key, field, value):
        self._conn.execute(
            "INSERT OR REPLACE INTO dropped_fields (entity_type, source_key, field, value)"
            " VALUES (?, ?, ?, ?)",
            (entity_type, source_key, field, json.dumps(value)),
        )

    def dropped_rows(self) -> list[dict]:
        rows = self._conn.execute(
            "SELECT * FROM dropped_fields ORDER BY entity_type, CAST(source_key AS INTEGER), field"
        )
        return [
            {
                "entity_type": r["entity_type"],
                "source_key": r["source_key"],
                "field": r["field"],
                "value": json.loads(r["value"]),
            }
            for r in rows
        ]

    # -- runs --

    def run_start(self, run_id, mode):
        self._conn.execute(
            "INSERT OR REPLACE INTO runs (run_id, mode, started_at) VALUES (?, ?, ?)",
            (run_id, mode, _now()),
        )
        self.commit()

    def run_finish(self, run_id, watermark):
        self._conn.execute(
            "UPDATE runs SET finished_at=?, watermark=? WHERE run_id=?",
            (_now(), watermark, run_id),
        )
        self.commit()

    def last_watermark(self) -> int | None:
        row = self._conn.execute(
            "SELECT watermark FROM runs WHERE finished_at IS NOT NULL"
            " ORDER BY finished_at DESC LIMIT 1"
        ).fetchone()
        return row["watermark"] if row else None

    def runs(self) -> list[dict]:
        return [dict(r) for r in self._conn.execute("SELECT * FROM runs ORDER BY started_at")]
