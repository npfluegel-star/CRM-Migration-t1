"""Acceptance 5 — Translation.

Deal stages map to the correct Opportunity statuses, and unmapped
industry / picklist values are flagged (quarantined), never guessed.
"""

from conftest import new_pipeline

from migrator.connectors.mock_target.connector import INDUSTRY_TO_VERTICAL

STAGE_TO_STATUS = {
    "prospect": "Open",
    "negotiation": "Open",
    "won": "Closed Won",
    "lost": "Closed Lost",
}


def test_stage_and_industry_translation(small_ws):
    ws, manifest = small_ws
    pipeline = new_pipeline(ws)
    report = pipeline.run_full()
    assert report["ok"] is True

    state = pipeline.state
    opportunities = pipeline.target.dump("deal")

    # Every migrated deal's stage was translated to the right status.
    translated = 0
    for deal in pipeline.source_crm.list_records("deal"):
        tid = state.remap_get("deal", str(deal["id"]))
        if tid is None:
            continue
        assert opportunities[tid]["status"] == STAGE_TO_STATUS[deal["stage"]]
        translated += 1
    assert translated == manifest["expected"]["opportunities"]
    assert translated > 0

    # Every migrated org's industry maps to exactly the declared vertical.
    accounts = pipeline.target.dump("company")
    for org in pipeline.source_crm.list_records("org"):
        tid = state.remap_get("company", str(org["id"]))
        if tid is None:
            continue
        assert accounts[tid]["vertical"] == INDUSTRY_TO_VERTICAL[org["industry"]]

    # Unmapped values were flagged, not guessed: the records are
    # quarantined with the picklist reason and absent from the target.
    quarantine = {
        (q["entity_type"], q["source_key"]): q["reason"]
        for q in pipeline.state.quarantine_rows()
    }
    target_account_names = {a["name"] for a in accounts.values()}
    for org_id in manifest["unmapped_industry_orgs"]:
        assert quarantine[("company", str(org_id))] == "unmapped_picklist:industry"
        assert state.remap_get("company", str(org_id)) is None
        assert pipeline.source_crm.get("org", org_id)["name"] not in target_account_names
    for deal_id in manifest["bad_stage_deals"]:
        assert quarantine[("deal", str(deal_id))] == "unmapped_picklist:stage"
        assert state.remap_get("deal", str(deal_id)) is None
