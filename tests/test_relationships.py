"""Acceptance 2 — Relationship integrity.

Every target Contact's account corresponds to the correct source Org via
the remap table; every Opportunity is attached to the right Account; and
every Org<->Person reference cycle was resolved by patching.
"""

from conftest import new_pipeline


def test_relationship_graph(small_ws):
    ws, manifest = small_ws
    pipeline = new_pipeline(ws)
    report = pipeline.run_full()
    assert report["ok"] is True
    assert report["integrity"]["ok"] is True
    assert report["integrity"]["references_checked"] > 0

    state = pipeline.state
    contacts = pipeline.target.dump("contact")
    opportunities = pipeline.target.dump("deal")
    accounts = pipeline.target.dump("company")

    quarantined_contacts = set(manifest["expected"]["quarantine"]["contact"])
    quarantined_deals = set(manifest["expected"]["quarantine"]["deal"])
    survivor_of = {str(b): str(a) for a, b in manifest["duplicate_pairs"]}

    # Every migrated Person's Contact hangs off the Account of its source
    # employer Org, traced through the remap table.
    for person in pipeline.source_crm.list_records("person"):
        key = str(person["id"])
        contact_tid = state.remap_get("contact", key)
        if key in quarantined_contacts:
            assert contact_tid is None
            continue
        assert contact_tid is not None
        if key in survivor_of:
            # duplicate loser: remapped onto the survivor's contact
            assert contact_tid == state.remap_get("contact", survivor_of[key])
            continue
        expected_account = state.remap_get("company", str(person["employer_org_id"]))
        assert contacts[contact_tid]["company_target_id"] == expected_account

    # Every migrated Deal's Opportunity is attached to the right Account.
    for deal in pipeline.source_crm.list_records("deal"):
        key = str(deal["id"])
        opp_tid = state.remap_get("deal", key)
        if key in quarantined_deals:
            assert opp_tid is None
            continue
        assert opp_tid is not None
        expected_account = state.remap_get("company", str(deal["org_id"]))
        assert opportunities[opp_tid]["company_target_id"] == expected_account

    # Every cycle was resolved: each valid Org's Account points at the
    # Contact of its primary Person (or the merge survivor); patches that
    # could not resolve (malformed primary) were skipped and flagged.
    expected_patches = manifest["expected"]["patches"]
    skipped = {
        (p["entity_type"], p["source_key"]) for p in report["patches"]["skipped"]
    }
    for org_key, expected_person in expected_patches.items():
        account_tid = state.remap_get("company", org_key)
        assert account_tid is not None
        actual = accounts[account_tid]["primary_contact_target_id"]
        if expected_person is None:
            assert actual is None
            assert ("company", org_key) in skipped
        else:
            assert actual == state.remap_get("contact", expected_person)
            assert actual is not None
    assert report["patches"]["open"] == 0
