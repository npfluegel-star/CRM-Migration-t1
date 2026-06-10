"""Acceptance 1 — Completeness.

A full run with fault injection ON migrates 100% of valid records; every
invalid record is quarantined with a reason and appears in the report.
No silent drops, no unhandled exception aborts the run.
"""

from conftest import new_pipeline


def test_full_run_completeness(small_ws):
    ws, manifest = small_ws
    pipeline = new_pipeline(ws)
    report = pipeline.run_full()  # must not raise despite 15% fault injection

    assert report["ok"] is True
    expected = manifest["expected"]

    # 100% of valid records made it.
    assert pipeline.target.counts() == {
        "company": expected["accounts"],
        "contact": expected["contacts"],
        "deal": expected["opportunities"],
    }

    # Every invalid record is quarantined, with exactly the right reason.
    got = {
        (q["entity_type"], q["source_key"]): q["reason"]
        for q in pipeline.state.quarantine_rows()
    }
    want = {
        (etype, source_key): reason
        for etype, members in expected["quarantine"].items()
        for source_key, reason in members.items()
    }
    assert got == want

    # Quarantined records appear in the report.
    reported = {(q["entity_type"], q["source_key"]) for q in report["quarantine"]["records"]}
    assert reported == set(want)

    # Duplicates were resolved (merged), not dropped and not duplicated.
    losers = {str(b) for _, b in manifest["duplicate_pairs"]}
    merged = {m["source_key"] for m in report["duplicates_merged"]}
    assert merged == losers

    # Nothing fell through the cracks and nothing is left to retry.
    assert report["unaccounted"] == []
    assert report["failed_retryable"] == []

    # Custom fields were dropped with a logged record, not silently.
    dropped = {(d["source_key"], d["field"]) for d in pipeline.state.dropped_rows()}
    want_dropped = {
        (str(org_id), field)
        for org_id in manifest["custom_field_orgs"]
        for field in ("fax_machine_count", "legacy_crm_id")
    }
    assert dropped == want_dropped
    assert report["dropped_fields"]["count"] == len(want_dropped)
