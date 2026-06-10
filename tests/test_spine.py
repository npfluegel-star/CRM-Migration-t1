"""The first checkpoint plus small unit tests of the spine."""

import pytest

from migrator.connectors.errors import ThrottleError
from migrator.connectors.mock_source.crm import MockSourceCRM
from migrator.connectors.mock_target.crm import MockTargetCRM
from migrator.engine.clock import SimulatedClock
from migrator.engine.pipeline import Pipeline, WorkspaceConfig
from migrator.engine.resolve import creation_order


def test_single_contact_linked_and_second_run_creates_nothing(tmp_path):
    """One Org + one Person (a reference cycle) end to end: the Contact is
    associated to its Account, the cycle is patched, and a second run
    performs zero target writes."""
    ws = tmp_path / "ws"
    ws.mkdir()
    WorkspaceConfig(fail_rate=0.0).save(ws)
    crm = MockSourceCRM(ws / "source_crm.db")
    org_id = crm.add_org("Acme", "acme.example.com", "software")
    person_id = crm.add_person("Ada Lovelace", "ada@acme.example.com", org_id)
    crm.update_org(org_id, primary_contact_person_id=person_id)
    crm.commit()

    pipeline = Pipeline(ws, clock=SimulatedClock())
    report = pipeline.run_full()
    assert report["ok"] is True

    accounts = pipeline.target_crm.list_accounts()
    contacts = pipeline.target_crm.list_contacts()
    assert len(accounts) == 1 and len(contacts) == 1
    assert contacts[0]["account_id"] == accounts[0]["id"]
    assert accounts[0]["primary_contact_id"] == contacts[0]["id"]  # cycle patched
    assert accounts[0]["vertical"] == "Technology"
    assert pipeline.state.remap_get("company", str(org_id)) == accounts[0]["id"]
    assert pipeline.state.remap_get("contact", str(person_id)) == contacts[0]["id"]

    writes_before = pipeline.target_crm.write_log_count()
    report2 = Pipeline(ws, clock=SimulatedClock()).run_full()
    assert report2["ok"] is True
    assert pipeline.target_crm.write_log_count() == writes_before
    assert len(pipeline.target_crm.list_accounts()) == 1
    assert len(pipeline.target_crm.list_contacts()) == 1


def test_creation_order_is_topological():
    assert creation_order() == ["company", "contact", "deal"]


def test_rate_limit_throttles_and_recovers(tmp_path):
    clock = SimulatedClock()
    crm = MockTargetCRM(tmp_path / "t.db", clock=clock, fail_rate=0.0, rate_limit=5, seed=1)
    for i in range(5):
        crm.create_account(f"A{i}", f"a{i}.example.com", "Technology")
    with pytest.raises(ThrottleError) as excinfo:
        crm.create_account("A5", "a5.example.com", "Technology")
    assert excinfo.value.retry_after > 0
    clock.sleep(excinfo.value.retry_after)
    crm.create_account("A5", "a5.example.com", "Technology")
    assert crm.counts()["accounts"] == 6
