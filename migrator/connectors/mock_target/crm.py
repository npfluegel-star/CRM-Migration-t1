"""MockTargetCRM: the system being migrated into. Deliberately adversarial.

- Assigns its own UUID ids on create (forces durable remapping).
- Contact/Opportunity creates reject unknown account_id (forces ordering).
- Contact creates reject duplicate email addresses (forces dedup
  resolution, not blind retries).
- Every write can fail transiently with a configurable probability, and a
  token-bucket rate limit (default 50 writes/sec against the injected
  clock) raises throttle errors the engine must back off on.
- Optional crash hook (``crash_after_writes``) hard-kills the process via
  os._exit *after* a write has committed — the nastiest possible moment
  for the engine, which has not yet recorded the write in its ledger.

State persists to SQLite so a killed process resumes with data intact.
"""

from __future__ import annotations

import json
import os
import random
import re
import sqlite3
import uuid

from ...engine.clock import Clock, RealClock
from ..errors import (
    DuplicateError,
    ReferentialIntegrityError,
    ThrottleError,
    TransientError,
    ValidationError,
)

ALLOWED_VERTICALS = (
    "Technology",
    "Financial Services",
    "Healthcare",
    "Consumer Goods",
    "Industrial",
    "Logistics",
)
ALLOWED_STATUSES = ("Open", "Closed Won", "Closed Lost")

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    id TEXT PRIMARY KEY,
    company_name TEXT NOT NULL,
    domain TEXT,
    vertical TEXT NOT NULL,
    primary_contact_id TEXT
);
CREATE TABLE IF NOT EXISTS contacts (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email_address TEXT NOT NULL UNIQUE,
    account_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS opportunities (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    value_usd REAL,
    status TEXT NOT NULL,
    account_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS write_log (
    n INTEGER PRIMARY KEY AUTOINCREMENT,
    op TEXT NOT NULL,
    object_type TEXT NOT NULL,
    target_id TEXT NOT NULL
);
"""


class _TokenBucket:
    def __init__(self, rate: float, capacity: float, clock: Clock):
        self._rate = float(rate)
        self._capacity = float(capacity)
        self._clock = clock
        self._tokens = float(capacity)
        self._last = clock.now()

    def take(self):
        now = self._clock.now()
        self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
        self._last = now
        if self._tokens < 1.0:
            raise ThrottleError((1.0 - self._tokens) / self._rate)
        self._tokens -= 1.0


class MockTargetCRM:
    def __init__(self, db_path, clock: Clock | None = None, fail_rate: float = 0.15,
                 rate_limit: float = 50.0, seed: int = 20260610,
                 crash_after_writes: int | None = None):
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        self._clock = clock or RealClock()
        self._fail_rate = fail_rate
        self._rng = random.Random(seed)
        self._bucket = _TokenBucket(rate_limit, rate_limit, self._clock)
        self._crash_after = crash_after_writes
        self._writes_this_process = 0

    # -- adversarial write gate --

    def _gate(self):
        self._bucket.take()
        if self._fail_rate and self._rng.random() < self._fail_rate:
            raise TransientError("simulated transient failure")

    def _committed_write(self, op: str, object_type: str, target_id: str):
        self._conn.execute(
            "INSERT INTO write_log (op, object_type, target_id) VALUES (?, ?, ?)",
            (op, object_type, target_id),
        )
        self._conn.commit()
        self._writes_this_process += 1
        if self._crash_after is not None and self._writes_this_process >= self._crash_after:
            # Simulate a hard process death immediately after the provider
            # committed the write but before the caller could record it.
            os._exit(137)

    # -- account writes --

    def create_account(self, company_name, domain, vertical, primary_contact_id=None) -> str:
        self._gate()
        self._check_vertical(vertical)
        if primary_contact_id is not None:
            self._check_contact_exists(primary_contact_id)
        account_id = str(uuid.uuid4())
        self._conn.execute(
            "INSERT INTO accounts (id, company_name, domain, vertical, primary_contact_id)"
            " VALUES (?, ?, ?, ?, ?)",
            (account_id, company_name, domain, vertical, primary_contact_id),
        )
        self._committed_write("create", "account", account_id)
        return account_id

    def update_account(self, account_id, **fields):
        self._gate()
        self._check_known_fields(fields, ("company_name", "domain", "vertical", "primary_contact_id"))
        self._check_exists("accounts", account_id)
        if "vertical" in fields:
            self._check_vertical(fields["vertical"])
        if fields.get("primary_contact_id") is not None:
            self._check_contact_exists(fields["primary_contact_id"])
        self._apply_update("accounts", account_id, fields)
        self._committed_write("update", "account", account_id)

    # -- contact writes --

    def create_contact(self, name, email_address, account_id) -> str:
        self._gate()
        self._check_email(email_address)
        self._check_account_exists(account_id)
        existing = self.find_contact_by_email(email_address)
        if existing is not None:
            raise DuplicateError(
                f"a contact with email {email_address!r} already exists", existing["id"]
            )
        contact_id = str(uuid.uuid4())
        self._conn.execute(
            "INSERT INTO contacts (id, name, email_address, account_id) VALUES (?, ?, ?, ?)",
            (contact_id, name, email_address, account_id),
        )
        self._committed_write("create", "contact", contact_id)
        return contact_id

    def update_contact(self, contact_id, **fields):
        self._gate()
        self._check_known_fields(fields, ("name", "email_address", "account_id"))
        self._check_exists("contacts", contact_id)
        if "email_address" in fields:
            self._check_email(fields["email_address"])
            existing = self.find_contact_by_email(fields["email_address"])
            if existing is not None and existing["id"] != contact_id:
                raise DuplicateError(
                    f"a contact with email {fields['email_address']!r} already exists",
                    existing["id"],
                )
        if "account_id" in fields:
            self._check_account_exists(fields["account_id"])
        self._apply_update("contacts", contact_id, fields)
        self._committed_write("update", "contact", contact_id)

    # -- opportunity writes --

    def create_opportunity(self, name, value_usd, status, account_id) -> str:
        self._gate()
        self._check_status(status)
        self._check_account_exists(account_id)
        opportunity_id = str(uuid.uuid4())
        self._conn.execute(
            "INSERT INTO opportunities (id, name, value_usd, status, account_id)"
            " VALUES (?, ?, ?, ?, ?)",
            (opportunity_id, name, value_usd, status, account_id),
        )
        self._committed_write("create", "opportunity", opportunity_id)
        return opportunity_id

    def update_opportunity(self, opportunity_id, **fields):
        self._gate()
        self._check_known_fields(fields, ("name", "value_usd", "status", "account_id"))
        self._check_exists("opportunities", opportunity_id)
        if "status" in fields:
            self._check_status(fields["status"])
        if "account_id" in fields:
            self._check_account_exists(fields["account_id"])
        self._apply_update("opportunities", opportunity_id, fields)
        self._committed_write("update", "opportunity", opportunity_id)

    # -- reads (not rate limited, not fault injected) --

    def get_account(self, account_id):
        return self._get("accounts", account_id)

    def get_contact(self, contact_id):
        return self._get("contacts", contact_id)

    def get_opportunity(self, opportunity_id):
        return self._get("opportunities", opportunity_id)

    def list_accounts(self):
        return self._list("accounts")

    def list_contacts(self):
        return self._list("contacts")

    def list_opportunities(self):
        return self._list("opportunities")

    def find_contact_by_email(self, email_address):
        row = self._conn.execute(
            "SELECT * FROM contacts WHERE email_address=?", (email_address,)
        ).fetchone()
        return dict(row) if row else None

    def find_account(self, company_name, domain):
        row = self._conn.execute(
            "SELECT * FROM accounts WHERE company_name=? AND domain IS ?",
            (company_name, domain),
        ).fetchone()
        return dict(row) if row else None

    def find_opportunity(self, name, account_id):
        row = self._conn.execute(
            "SELECT * FROM opportunities WHERE name=? AND account_id=?",
            (name, account_id),
        ).fetchone()
        return dict(row) if row else None

    def counts(self) -> dict:
        return {
            "accounts": self._count("accounts"),
            "contacts": self._count("contacts"),
            "opportunities": self._count("opportunities"),
        }

    def write_log_count(self) -> int:
        return self._count("write_log")

    def write_log_entries(self, after: int = 0) -> list[dict]:
        rows = self._conn.execute(
            "SELECT * FROM write_log WHERE n > ? ORDER BY n", (after,)
        )
        return [dict(r) for r in rows]

    # -- helpers --

    def _get(self, table, record_id):
        row = self._conn.execute(f"SELECT * FROM {table} WHERE id=?", (record_id,)).fetchone()
        return dict(row) if row else None

    def _list(self, table):
        return [dict(r) for r in self._conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]

    def _count(self, table) -> int:
        return self._conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def _apply_update(self, table, record_id, fields):
        assignments = ", ".join(f"{name}=?" for name in fields)
        self._conn.execute(
            f"UPDATE {table} SET {assignments} WHERE id=?", (*fields.values(), record_id)
        )

    @staticmethod
    def _check_known_fields(fields, allowed):
        unknown = set(fields) - set(allowed)
        if unknown:
            raise ValidationError(f"unknown fields: {sorted(unknown)}")

    def _check_exists(self, table, record_id):
        if self._get(table, record_id) is None:
            raise ReferentialIntegrityError(f"no such record in {table}: {record_id}")

    def _check_account_exists(self, account_id):
        if account_id is None or self._get("accounts", account_id) is None:
            raise ReferentialIntegrityError(f"account_id does not exist: {account_id}")

    def _check_contact_exists(self, contact_id):
        if self._get("contacts", contact_id) is None:
            raise ReferentialIntegrityError(f"contact_id does not exist: {contact_id}")

    @staticmethod
    def _check_vertical(vertical):
        if vertical not in ALLOWED_VERTICALS:
            raise ValidationError(f"unknown vertical: {vertical!r}")

    @staticmethod
    def _check_status(status):
        if status not in ALLOWED_STATUSES:
            raise ValidationError(f"unknown status: {status!r}")

    @staticmethod
    def _check_email(email_address):
        if not email_address or not _EMAIL_RE.match(email_address):
            raise ValidationError(f"invalid email address: {email_address!r}")
