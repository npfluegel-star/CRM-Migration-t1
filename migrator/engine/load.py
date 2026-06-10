"""Load stage: idempotent, crash-safe upserts into the target.

Every operation is recorded in the migration ledger. The contract per
record:

1. If the ledger already shows success (and the remap table has its
   target id), skip — re-runs create nothing.
2. Otherwise a 'pending' ledger row is committed *before* the create is
   attempted. If any prior attempt exists, the loader first does a
   natural-key lookup in the target and adopts the record if found —
   this closes the crash window where the target committed a create but
   the process died before the ledger could record it.
3. Transient failures retry with exponential backoff; throttle errors
   back off for the provider-suggested interval; duplicate rejections
   are *resolved* by remapping to the existing target record; hard
   validation failures quarantine the record and the run continues.

The patch phase applies deferred (cycle-breaking) references after all
loads, with the same idempotency guarantees via the patch ledger.
"""

from __future__ import annotations

from collections import Counter

from ..canonical.model import ref_spec, ref_specs_for
from ..connectors.errors import (
    DuplicateError,
    ReferentialIntegrityError,
    ThrottleError,
    TransientError,
    ValidationError,
)
from .resolve import creation_order


class RetriesExhausted(Exception):
    pass


class Loader:
    def __init__(self, state, target, clock, run_id,
                 max_attempts: int = 10, backoff_base: float = 0.2, backoff_cap: float = 5.0):
        self.state = state
        self.target = target
        self.clock = clock
        self.run_id = run_id
        self.max_attempts = max_attempts
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.counters: Counter = Counter()

    def run(self, scope=None, delta=False) -> Counter:
        for entity_type in creation_order():
            records = self.state.canonical_records(
                entity_type=entity_type, status="ok", scope=scope, ordered=True
            )
            for record in records:
                self._load_one(record, delta)
        return self.counters

    # -- single record --

    def _load_one(self, record, delta):
        etype, key = record.entity_type, record.source_key
        refs = {}
        for spec in ref_specs_for(etype):
            if spec.deferrable:
                continue
            ref = record.refs.get(spec.field)
            if ref is None:
                continue
            target_id = self.state.remap_get(ref.entity_type, ref.source_key)
            if target_id is None:
                # Referenced record exists canonically but never made it
                # into the target (e.g. its retries were exhausted). Fail
                # this record retryably; a re-run picks both up.
                self._record(etype, key, "create", None, "failed",
                             f"unresolved reference {spec.field} -> {ref.entity_type}:{ref.source_key}")
                self.counters["failed"] += 1
                return
            refs[spec.field] = target_id

        already_loaded = self.state.ledger_has_succeeded(etype, key) and \
            self.state.remap_get(etype, key) is not None
        if already_loaded:
            if delta:
                self._update(record, refs)
            else:
                self.counters["skipped"] += 1
            return

        # Crash recovery: any prior attempt means the target may already
        # hold this record even though the ledger never saw the success.
        if self.state.ledger_latest(etype, key) is not None:
            existing = self.target.find_existing(record, refs)
            if existing is not None:
                self.state.remap_put(etype, key, existing)
                self._record(etype, key, "adopt", existing, "succeeded", None)
                self.counters["adopted"] += 1
                return

        self._record(etype, key, "create", None, "pending", None)
        try:
            target_id = self._with_retries(lambda: self.target.create(record, refs))
        except DuplicateError as exc:
            self._resolve_duplicate(record, refs, exc)
            return
        except (ValidationError, ReferentialIntegrityError) as exc:
            self._record(etype, key, "create", None, "failed", str(exc))
            self.state.quarantine_put(etype, key, "target_rejected", {"error": str(exc)})
            self.state.set_canonical_status(etype, key, "quarantined")
            self.state.commit()
            self.counters["quarantined_at_load"] += 1
            return
        except RetriesExhausted as exc:
            self._record(etype, key, "create", None, "failed", f"retries exhausted: {exc}")
            self.counters["failed"] += 1
            return
        self.state.remap_put(etype, key, target_id)
        self._record(etype, key, "create", target_id, "succeeded", None)
        self.counters["created"] += 1

    def _resolve_duplicate(self, record, refs, exc):
        """The target rejected a create as a duplicate. Resolve it: map
        this source record onto the existing target record. If another
        source record already owns that target id this is a true
        duplicate merge; otherwise we are adopting our own earlier write."""
        etype, key = record.entity_type, record.source_key
        existing = exc.existing_id or self.target.find_existing(record, refs)
        if existing is None:
            self._record(etype, key, "create", None, "failed", str(exc))
            self.state.quarantine_put(etype, key, "duplicate_unresolvable", {"error": str(exc)})
            self.state.set_canonical_status(etype, key, "quarantined")
            self.state.commit()
            self.counters["quarantined_at_load"] += 1
            return
        owner = self.state.remap_source_for(etype, existing)
        if owner is not None and owner != key:
            self.state.remap_put(etype, key, existing)
            self._record(etype, key, "merge", existing, "succeeded",
                         f"duplicate of {etype}:{owner}; merged")
            self.counters["merged"] += 1
        else:
            self.state.remap_put(etype, key, existing)
            self._record(etype, key, "adopt", existing, "succeeded", None)
            self.counters["adopted"] += 1

    def _update(self, record, refs):
        etype, key = record.entity_type, record.source_key
        target_id = self.state.remap_get(etype, key)
        try:
            self._with_retries(lambda: self.target.update(target_id, record, refs))
        except (ValidationError, ReferentialIntegrityError, DuplicateError) as exc:
            self._record(etype, key, "update", target_id, "failed", str(exc))
            self.state.quarantine_put(etype, key, "target_rejected_update", {"error": str(exc)})
            self.state.commit()
            self.counters["update_failed"] += 1
            return
        except RetriesExhausted as exc:
            self._record(etype, key, "update", target_id, "failed", f"retries exhausted: {exc}")
            self.counters["failed"] += 1
            return
        self._record(etype, key, "update", target_id, "succeeded", None)
        self.counters["updated"] += 1

    # -- deferred-reference patches --

    def patch_phase(self) -> Counter:
        for row in self.state.patch_rows(status="pending"):
            etype, key, field = row["entity_type"], row["source_key"], row["field"]
            spec = ref_spec(etype, field)
            target_id = self.state.remap_get(etype, key)
            if target_id is None:
                self.state.patch_mark(etype, key, field, "skipped", "record not in target")
                self.state.commit()
                self.counters["patch_skipped"] += 1
                continue
            ref_target_id = None
            if row["ref_key"] is not None:
                ref_target_id = self.state.remap_get(spec.target_type, row["ref_key"])
                if ref_target_id is None:
                    self.state.patch_mark(
                        etype, key, field, "skipped",
                        f"reference {spec.target_type}:{row['ref_key']} not in target",
                    )
                    self.state.commit()
                    self.counters["patch_skipped"] += 1
                    continue
            try:
                self._with_retries(
                    lambda: self.target.patch_ref(etype, target_id, field, ref_target_id)
                )
            except (RetriesExhausted, ValidationError, ReferentialIntegrityError) as exc:
                self.state.patch_mark(etype, key, field, "failed", str(exc))
                self.state.commit()
                self.counters["patch_failed"] += 1
                continue
            self.state.patch_mark(etype, key, field, "done")
            self.state.commit()
            self.counters["patched"] += 1
        return self.counters

    # -- plumbing --

    def _record(self, object_type, source_id, op, target_id, status, error):
        self.state.ledger_append(self.run_id, object_type, source_id, op, target_id, status, error)
        self.state.commit()

    def _with_retries(self, fn):
        attempts = 0
        throttles = 0
        while True:
            try:
                return fn()
            except TransientError as exc:
                attempts += 1
                if attempts >= self.max_attempts:
                    raise RetriesExhausted(str(exc)) from exc
                self.clock.sleep(min(self.backoff_cap, self.backoff_base * (2 ** (attempts - 1))))
            except ThrottleError as exc:
                throttles += 1
                if throttles > 100_000:
                    raise RetriesExhausted("persistently throttled") from exc
                self.clock.sleep(max(exc.retry_after, 0.001))
