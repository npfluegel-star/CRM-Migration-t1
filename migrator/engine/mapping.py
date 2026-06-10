"""Map stage: raw staged records -> canonical, driven by declarative config.

Each source connector publishes ``EntityMap`` configs describing, per
object and per field, how raw provider data becomes canonical. Picklist
values are translated through explicit tables; unmapped values are
flagged and the record quarantined, never guessed. Custom fields with no
target home are dropped with a logged record.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from ..canonical.model import CanonicalRecord, Ref, ref_specs_for, validate


@dataclass(frozen=True)
class FieldMap:
    source: str
    dest: str
    translate: Mapping | None = None  # picklist translation table


@dataclass(frozen=True)
class RefMap:
    source: str
    dest: str
    entity_type: str


@dataclass(frozen=True)
class EntityMap:
    source_type: str
    canonical_type: str
    fields: tuple
    refs: tuple = ()
    custom_fields_key: str | None = None


def map_record(emap: EntityMap, source_id: str, payload: dict):
    """Returns (canonical record, blocking issues, dropped custom fields)."""
    fields = {}
    issues = []
    for fm in emap.fields:
        value = payload.get(fm.source)
        if fm.translate is not None and value is not None:
            if value in fm.translate:
                value = fm.translate[value]
            else:
                issues.append(
                    {"reason": f"unmapped_picklist:{fm.dest}", "field": fm.source, "value": value}
                )
                value = None
        fields[fm.dest] = value
    refs = {}
    for rm in emap.refs:
        raw = payload.get(rm.source)
        refs[rm.dest] = None if raw is None else Ref(rm.entity_type, str(raw))
    dropped = sorted((payload.get(emap.custom_fields_key) or {}).items()) if emap.custom_fields_key else []
    record = CanonicalRecord(emap.canonical_type, str(source_id), fields, refs)
    return record, issues, dropped


def run_map(state, source, target, run_id, scope=None):
    """Map staged rows (all, or just ``scope``) into the canonical store.

    Returns the set of (entity_type, source_key) canonical keys touched.
    Quarantines records with unmapped picklists, canonical validation
    failures, target-side unmapped values, and dangling required refs.
    """
    maps_by_type = {m.source_type: m for m in source.entity_maps()}
    canonical_scope = set()

    for source_type, source_id, payload in state.staged_rows(scope):
        emap = maps_by_type[source_type]
        record, issues, dropped = map_record(emap, source_id, payload)
        for fname, value in dropped:
            state.dropped_put(record.entity_type, record.source_key, fname, value)
            record.flags.append(f"dropped_field:{fname}")
        issues = issues + [{"reason": r} for r in validate(record)]
        issues = issues + [{"reason": r} for r in target.precheck(record)]
        reasons = list(dict.fromkeys(i["reason"] for i in issues))
        if reasons:
            state.upsert_canonical(record, status="quarantined", run_id=run_id)
            state.quarantine_put(record.entity_type, record.source_key, reasons[0], {"issues": issues})
        else:
            state.upsert_canonical(record, status="ok", run_id=run_id)
            state.quarantine_clear(record.entity_type, record.source_key)
        canonical_scope.add((record.entity_type, record.source_key))
    state.commit()

    # Second pass: required (non-deferrable) references must point at a
    # canonical-ok record. The ok-set is global, not scope-local, so a
    # delta record may reference something migrated in an earlier run.
    ok_keys = state.canonical_keys(status="ok")
    quarantined_keys = state.canonical_keys(status="quarantined")
    for etype, key in sorted(canonical_scope):
        if (etype, key) not in ok_keys:
            continue
        record = state.get_canonical(etype, key)
        for spec in ref_specs_for(etype):
            if spec.deferrable:
                continue
            ref = record.refs.get(spec.field)
            if ref is None:
                if spec.required:
                    _quarantine_ref(state, record, spec, None, "missing_reference")
                continue
            ref_key = (ref.entity_type, ref.source_key)
            if ref_key in ok_keys:
                continue
            reason = "parent_quarantined" if ref_key in quarantined_keys else "missing_reference"
            _quarantine_ref(state, record, spec, ref, reason)
    state.commit()
    return canonical_scope


def _quarantine_ref(state, record, spec, ref, reason):
    detail = {
        "issues": [
            {
                "reason": reason,
                "field": spec.field,
                "ref": None if ref is None else [ref.entity_type, ref.source_key],
            }
        ]
    }
    state.set_canonical_status(record.entity_type, record.source_key, "quarantined")
    state.quarantine_put(record.entity_type, record.source_key, reason, detail)
