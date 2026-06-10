"""Acceptance 3 — Idempotency.

Running the full migration a second time creates zero new target records
and zero duplicates: the target is byte-identical before and after.
"""

from conftest import new_pipeline
from helpers import target_raw_dump


def test_second_run_creates_nothing(small_ws):
    ws, _ = small_ws
    first = new_pipeline(ws)
    report1 = first.run_full()
    assert report1["ok"] is True

    snapshot = target_raw_dump(first.target_crm)
    writes = first.target_crm.write_log_count()
    ledger_rows = first.state.ledger_count()

    second = new_pipeline(ws)
    report2 = second.run_full()
    assert report2["ok"] is True

    # zero new records, zero duplicates, zero writes of any kind
    assert target_raw_dump(second.target_crm) == snapshot
    assert second.target_crm.write_log_count() == writes
    assert second.state.ledger_count() == ledger_rows
    assert report2["counts"]["target"] == report1["counts"]["target"]
