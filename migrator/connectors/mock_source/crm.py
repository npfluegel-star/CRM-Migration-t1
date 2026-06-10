"""MockSourceCRM: the legacy system being migrated away from.

Objects: Org, Person, Deal. Integer ids. Org.primary_contact_person_id
and Person.employer_org_id form a reference cycle. No referential
integrity is enforced (legacy data is messy by definition). Every write
bumps a monotonic change sequence so delta extraction can ask for
"everything changed since seq N". State persists to SQLite so the
process can be killed and resumed.
"""

from __future__ import annotations

import json
import sqlite3

_SCHEMA = """
CREATE TABLE IF NOT EXISTS orgs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    website TEXT,
    industry TEXT,
    primary_contact_person_id INTEGER,
    custom_fields TEXT NOT NULL DEFAULT '{}',
    seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS persons (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    full_name TEXT NOT NULL,
    email TEXT,
    employer_org_id INTEGER,
    seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS deals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    amount REAL,
    stage TEXT,
    org_id INTEGER,
    seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT OR IGNORE INTO meta (key, value) VALUES ('seq', 0);
"""

_TABLES = {"org": "orgs", "person": "persons", "deal": "deals"}
_FIELDS = {
    "org": ("name", "website", "industry", "primary_contact_person_id", "custom_fields"),
    "person": ("full_name", "email", "employer_org_id"),
    "deal": ("title", "amount", "stage", "org_id"),
}


class MockSourceCRM:
    def __init__(self, db_path):
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def commit(self):
        self._conn.commit()

    def _next_seq(self) -> int:
        cur = self._conn.execute("SELECT value FROM meta WHERE key='seq'")
        nxt = cur.fetchone()[0] + 1
        self._conn.execute("UPDATE meta SET value=? WHERE key='seq'", (nxt,))
        return nxt

    # -- writes (used by the fixture generator and delta-test mutations) --

    def add_org(self, name, website, industry, primary_contact_person_id=None, custom_fields=None) -> int:
        cur = self._conn.execute(
            "INSERT INTO orgs (name, website, industry, primary_contact_person_id, custom_fields, seq)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (name, website, industry, primary_contact_person_id,
             json.dumps(custom_fields or {}), self._next_seq()),
        )
        return cur.lastrowid

    def add_person(self, full_name, email, employer_org_id) -> int:
        cur = self._conn.execute(
            "INSERT INTO persons (full_name, email, employer_org_id, seq) VALUES (?, ?, ?, ?)",
            (full_name, email, employer_org_id, self._next_seq()),
        )
        return cur.lastrowid

    def add_deal(self, title, amount, stage, org_id) -> int:
        cur = self._conn.execute(
            "INSERT INTO deals (title, amount, stage, org_id, seq) VALUES (?, ?, ?, ?, ?)",
            (title, amount, stage, org_id, self._next_seq()),
        )
        return cur.lastrowid

    def update_org(self, org_id, **fields):
        self._update("org", org_id, fields)

    def update_person(self, person_id, **fields):
        self._update("person", person_id, fields)

    def update_deal(self, deal_id, **fields):
        self._update("deal", deal_id, fields)

    def _update(self, obj_type, record_id, fields):
        allowed = _FIELDS[obj_type]
        unknown = set(fields) - set(allowed)
        if unknown:
            raise KeyError(f"unknown {obj_type} fields: {sorted(unknown)}")
        if "custom_fields" in fields:
            fields = dict(fields, custom_fields=json.dumps(fields["custom_fields"] or {}))
        table = _TABLES[obj_type]
        assignments = ", ".join(f"{name}=?" for name in fields)
        cur = self._conn.execute(
            f"UPDATE {table} SET {assignments}, seq=? WHERE id=?",
            (*fields.values(), self._next_seq(), record_id),
        )
        if cur.rowcount != 1:
            raise ValueError(f"no such {obj_type}: {record_id}")

    # -- reads --

    def get(self, obj_type, record_id) -> dict | None:
        row = self._conn.execute(
            f"SELECT * FROM {_TABLES[obj_type]} WHERE id=?", (record_id,)
        ).fetchone()
        return self._to_dict(obj_type, row) if row else None

    def list_records(self, obj_type) -> list[dict]:
        rows = self._conn.execute(f"SELECT * FROM {_TABLES[obj_type]} ORDER BY id")
        return [self._to_dict(obj_type, r) for r in rows]

    def records_since(self, obj_type, seq) -> list[dict]:
        rows = self._conn.execute(
            f"SELECT * FROM {_TABLES[obj_type]} WHERE seq > ? ORDER BY id", (seq,)
        )
        return [self._to_dict(obj_type, r) for r in rows]

    def max_seq(self) -> int:
        return self._conn.execute("SELECT value FROM meta WHERE key='seq'").fetchone()[0]

    @staticmethod
    def _to_dict(obj_type, row) -> dict:
        record = {k: row[k] for k in row.keys() if k != "seq"}
        if obj_type == "org":
            record["custom_fields"] = json.loads(record["custom_fields"])
        return record
