"""Reconcile stage: prove the migration is correct.

Per-object counts (source vs target), a full relationship-integrity
check via the remap table, quarantine/dupe/dropped-field reporting, and
an accounting pass that guarantees no record was silently dropped:
every staged source record must be remapped, quarantined, or explicitly
failed-retryable. Emits machine-readable JSON and a human summary.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from ..canonical.model import COMPANY, CONTACT, DEAL, ref_spec, ref_specs_for


def run_reconcile(state, source, target, workspace=None) -> dict:
    maps_by_type = {m.source_type: m for m in source.entity_maps()}

    staged_counts = state.staged_counts()
    canonical_counts = state.canonical_counts()
    target_counts = target.counts()
    remap = state.remap_all()
    latest = state.ledger_latest_all()
    quarantine = state.quarantine_rows()
    quarantine_keys = {(q["entity_type"], q["source_key"]) for q in quarantine}

    ops = {k: row for k, row in latest.items() if row["status"] == "succeeded"}
    op_counts: dict = {}
    for row in ops.values():
        op_counts[row["op"]] = op_counts.get(row["op"], 0) + 1
    merged = sorted(
        (
            {"entity_type": k[0], "source_key": k[1], "target_id": row["target_id"], "note": row["error"]}
            for k, row in ops.items()
            if row["op"] == "merge"
        ),
        key=lambda m: (m["entity_type"], _numkey(m["source_key"])),
    )
    failed_retryable = sorted(
        (
            {"entity_type": k[0], "source_key": k[1], "error": row["error"]}
            for k, row in latest.items()
            if row["status"] == "failed" and k not in quarantine_keys
        ),
        key=lambda f: (f["entity_type"], _numkey(f["source_key"])),
    )
    failed_keys = {(f["entity_type"], f["source_key"]) for f in failed_retryable}

    # Accounting: every staged record must have a fate. No silent drops.
    unaccounted = []
    for source_type, source_id in sorted(state.staged_keys()):
        etype = maps_by_type[source_type].canonical_type
        key = (etype, source_id)
        if key in quarantine_keys or key in remap or key in failed_keys:
            continue
        unaccounted.append([etype, source_id])

    # Relationship integrity via the remap table.
    violations = []
    checked = 0
    dumps = {t: target.dump(t) for t in (COMPANY, CONTACT, DEAL)}
    for etype in (CONTACT, DEAL):
        for record in state.canonical_records(entity_type=etype, status="ok"):
            key = (etype, record.source_key)
            target_id = remap.get(key)
            if target_id is None:
                continue
            row = ops.get(key)
            if row is not None and row["op"] == "merge":
                continue  # merged dupes live under the surviving record
            target_row = dumps[etype].get(target_id)
            if target_row is None:
                violations.append({"kind": "missing_in_target", "entity_type": etype,
                                   "source_key": record.source_key, "target_id": target_id})
                continue
            for spec in ref_specs_for(etype):
                if spec.deferrable:
                    continue
                ref = record.refs.get(spec.field)
                if ref is None:
                    continue
                checked += 1
                expected = remap.get((ref.entity_type, ref.source_key))
                actual = target_row.get(f"{spec.field}_target_id")
                if expected != actual:
                    violations.append({
                        "kind": "wrong_reference", "entity_type": etype,
                        "source_key": record.source_key, "field": spec.field,
                        "expected_target_id": expected, "actual_target_id": actual,
                    })

    # Deferred-reference (cycle) patches.
    patch_rows = state.patch_rows()
    patches_done = [p for p in patch_rows if p["status"] == "done"]
    patches_skipped = [p for p in patch_rows if p["status"] == "skipped"]
    patches_open = [p for p in patch_rows if p["status"] in ("pending", "failed")]
    for p in patches_done:
        spec = ref_spec(p["entity_type"], p["field"])
        target_id = remap.get((p["entity_type"], p["source_key"]))
        target_row = dumps[p["entity_type"]].get(target_id, {})
        expected = remap.get((spec.target_type, p["ref_key"])) if p["ref_key"] else None
        actual = target_row.get(f"{p['field']}_target_id")
        checked += 1
        if expected != actual:
            violations.append({
                "kind": "wrong_patched_reference", "entity_type": p["entity_type"],
                "source_key": p["source_key"], "field": p["field"],
                "expected_target_id": expected, "actual_target_id": actual,
            })

    dropped = state.dropped_rows()
    dropped_by_field: dict = {}
    for d in dropped:
        dropped_by_field[d["field"]] = dropped_by_field.get(d["field"], 0) + 1

    quarantine_by_reason: dict = {}
    for q in quarantine:
        quarantine_by_reason[q["reason"]] = quarantine_by_reason.get(q["reason"], 0) + 1

    expected_in_target = {
        etype: len({tid for (et, _), tid in remap.items() if et == etype})
        for etype in (COMPANY, CONTACT, DEAL)
    }
    counts_match = expected_in_target == target_counts

    ok = (
        not unaccounted
        and not violations
        and not failed_retryable
        and not patches_open
        and counts_match
    )

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "ok": ok,
        "counts": {
            "source_staged": staged_counts,
            "canonical_ok": canonical_counts.get("ok", {}),
            "canonical_quarantined": canonical_counts.get("quarantined", {}),
            "target": target_counts,
            "expected_in_target": expected_in_target,
            "target_matches_expected": counts_match,
            "ledger_ops": op_counts,
        },
        "quarantine": {"by_reason": quarantine_by_reason, "records": quarantine},
        "duplicates_merged": merged,
        "dropped_fields": {"count": len(dropped), "by_field": dropped_by_field, "records": dropped},
        "patches": {
            "done": len(patches_done),
            "skipped": [
                {"entity_type": p["entity_type"], "source_key": p["source_key"],
                 "field": p["field"], "reason": p["error"]}
                for p in patches_skipped
            ],
            "open": len(patches_open),
        },
        "integrity": {"references_checked": checked, "violations": violations,
                      "ok": not violations},
        "failed_retryable": failed_retryable,
        "unaccounted": unaccounted,
        "runs": state.runs(),
    }
    if workspace is not None:
        path = workspace / "reconciliation.json"
        path.write_text(json.dumps(report, indent=2))
    return report


def _numkey(source_key: str):
    return (len(source_key), source_key)


def render_text(report: dict) -> str:
    c = report["counts"]
    lines = []
    lines.append("=" * 62)
    lines.append("MIGRATION RECONCILIATION REPORT")
    lines.append("=" * 62)
    lines.append(f"overall: {'OK' if report['ok'] else 'ATTENTION REQUIRED'}")
    lines.append("")
    lines.append("counts (source staged -> target):")
    lines.append(f"  {'object':<12}{'staged':>8}{'ok':>8}{'quar.':>8}{'target':>8}")
    staged = c["source_staged"]
    name_pairs = [("org", "company"), ("person", "contact"), ("deal", "deal")]
    label = {"company": "account", "contact": "contact", "deal": "opportunity"}
    for source_type, etype in name_pairs:
        lines.append(
            f"  {source_type + '->' + label[etype]:<22}"
            f"{staged.get(source_type, 0):>6}"
            f"{c['canonical_ok'].get(etype, 0):>8}"
            f"{c['canonical_quarantined'].get(etype, 0):>8}"
            f"{c['target'].get(etype, 0):>8}"
        )
    lines.append(f"  target counts match remap expectations: {c['target_matches_expected']}")
    lines.append("")
    integ = report["integrity"]
    lines.append(f"relationship integrity: {'OK' if integ['ok'] else 'VIOLATIONS'} "
                 f"({integ['references_checked']} references checked, "
                 f"{len(integ['violations'])} violations)")
    patches = report["patches"]
    lines.append(f"cycle patches: {patches['done']} applied, "
                 f"{len(patches['skipped'])} skipped (flagged), {patches['open']} open")
    for p in patches["skipped"][:10]:
        lines.append(f"    skipped {p['entity_type']}:{p['source_key']}.{p['field']} - {p['reason']}")
    lines.append("")
    q = report["quarantine"]
    total_q = sum(q["by_reason"].values())
    lines.append(f"quarantined records: {total_q}")
    for reason, n in sorted(q["by_reason"].items()):
        lines.append(f"  {reason:<32}{n:>6}")
    samples = q["records"][:8]
    for s in samples:
        lines.append(f"    e.g. {s['entity_type']}:{s['source_key']} - {s['reason']}")
    lines.append("")
    lines.append(f"duplicates merged into existing records: {len(report['duplicates_merged'])}")
    for m in report["duplicates_merged"][:8]:
        lines.append(f"    {m['entity_type']}:{m['source_key']} -> {m['target_id']} ({m['note']})")
    lines.append("")
    d = report["dropped_fields"]
    lines.append(f"custom fields dropped (no target home, logged): {d['count']}")
    for fname, n in sorted(d["by_field"].items()):
        lines.append(f"  {fname:<32}{n:>6}")
    lines.append("")
    if report["failed_retryable"]:
        lines.append(f"FAILED (retryable on next run): {len(report['failed_retryable'])}")
        for f in report["failed_retryable"][:10]:
            lines.append(f"    {f['entity_type']}:{f['source_key']} - {f['error']}")
    if report["unaccounted"]:
        lines.append(f"UNACCOUNTED RECORDS (bug!): {report['unaccounted']}")
    else:
        lines.append("silent drops: none (every staged record is remapped, "
                      "quarantined, or explicitly failed)")
    lines.append("=" * 62)
    return "\n".join(lines)
