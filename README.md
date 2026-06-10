# CRM Migration Engine

A self-contained migration engine that moves all data from one CRM to
another while preserving relationships, surviving failures, and proving
its own correctness. Python 3.11+ standard library plus `pytest`; SQLite
for all durable state; no network anywhere.

It runs against two deliberately adversarial **mock providers**:

- **MockSourceCRM** (`Org`/`Person`/`Deal`, integer ids, a reference
  cycle between `Org.primary_contact_person_id` and
  `Person.employer_org_id`, no referential integrity — legacy data).
- **MockTargetCRM** (`Account`/`Contact`/`Opportunity`, a different
  model): assigns its own UUIDs, rejects Contacts whose Account doesn't
  exist yet, rejects duplicate Contact emails, fails ~15% of writes
  transiently, rate-limits at 50 writes/sec, and can hard-kill the
  process immediately *after* committing a write (the worst crash
  window). `Account.primary_contact_id` exists so the Org↔Person cycle
  is verifiably resolved in the target.

## Two commands

```bash
python -m migrator demo   # full run on 5k orgs / 12k persons / 8k deals + reconciliation report
pytest                    # the acceptance suite
```

The demo runs with fault injection and rate limiting **on**, against a
simulated clock so backoff/throttling logic executes without wall-clock
waits (add `--real-clock` if you want to feel the rate limit). Re-run it
with the printed `--workspace` to watch an idempotent second pass.

## Why a canonical model

With direct source→target mappings, N sources and M targets need N×M
mapping layers. Here every source connector maps *into* a provider-neutral
canonical model (`company`, `contact`, `deal` + a declared relationship
graph in `migrator/canonical/model.py`) and every target connector maps
*out* of it — N+M connectors total. The engine (ordering, remapping,
idempotency, retries, cycle patching, reconciliation, delta) is written
once against the canonical model and never changes when a provider is
added.

## Pipeline

Each stage persists to SQLite (`engine.db`) and can be re-run alone;
resuming an interrupted migration is just running it again.

1. **Extract** — raw provider records land in `staging_raw` before any
   transform; re-running transforms never re-hits the source.
2. **Map** — declarative per-object/per-field config + picklist tables
   (`engine/mapping.py`, configs in the connectors). Unmapped picklist
   values are quarantined, never guessed; custom fields with no target
   home are dropped *with a logged record* (`dropped_fields`).
3. **Resolve** — topological creation order from the canonical graph.
   Cycles are broken via `deferrable` edges: create with the reference
   null, patch after both ends exist (`patches` ledger).
4. **Load** — idempotent upserts recording every operation in the
   migration ledger; succeeded records are skipped on re-run. A
   'pending' ledger row is committed *before* each create, so after a
   crash the loader knows to do a natural-key lookup and adopt a record
   the target committed but the ledger never saw. Transient errors get
   exponential backoff, throttles get provider-suggested backoff,
   duplicate rejections are resolved by remapping onto the existing
   record, validation rejections are quarantined — the run never aborts.
5. **Reconcile** — per-object counts, full relationship-integrity check
   through the remap table, quarantine/dupe/dropped-field reporting, and
   an accounting pass proving zero silent drops. JSON + human summary.
6. **Delta** — re-extract changes after the stored watermark (the
   source's monotonic change sequence), update existing records via the
   remap table, create only the genuinely new. Zero duplicates.

## Adding a new connector

1. Create `migrator/connectors/<provider>/`.
2. **Source**: implement the four-method `SourceConnector` protocol
   (`connectors/base.py`) — `extract_all`, `extract_since`,
   `current_watermark`, and `entity_maps()` returning declarative
   `EntityMap` configs (field maps, picklist tables, ref fields) that
   translate your provider's objects into canonical `company` /
   `contact` / `deal`.
3. **Target**: implement the `TargetConnector` protocol — `precheck`
   (report canonical values your provider can't express), `create`,
   `update`, `patch_ref`, `find_existing` (a natural-key lookup, used
   for crash recovery and dedup), `counts`, `dump`. Raise the shared
   error types in `connectors/errors.py` for transient / throttle /
   duplicate / validation failures and the engine's retry, backoff,
   merge, and quarantine machinery applies automatically.
4. Wire it into a `Pipeline` (or a copy of it) in place of the mock.

That's the whole job: no engine changes, no per-pair mapping layer.

## Layout

```
migrator/
  canonical/      # the provider-neutral model + relationship graph
  connectors/     # errors, protocols, mock_source/, mock_target/
  engine/         # state, extract, mapping, resolve, load, reconcile, delta, pipeline, clock
  fixtures/       # deterministic landmine generator + manifest
tests/            # acceptance criteria, one file per criterion
```

## Acceptance criteria → tests

| Criterion | Test |
| --- | --- |
| Completeness, no silent drops | `tests/test_completeness.py` |
| Relationship integrity + cycle patching | `tests/test_relationships.py` |
| Idempotent re-run (zero new records) | `tests/test_idempotency.py` |
| Kill mid-load, resume == uninterrupted | `tests/test_resilience.py` |
| Stage/status + picklist translation | `tests/test_translation.py` |
| Delta touches exactly the changed 100 | `tests/test_delta.py` |
| First-checkpoint spine + rate limiter | `tests/test_spine.py` |
