"""Acceptance 6 — Delta.

After a clean run, add 50 and update 50 source records, re-run in delta
mode, and assert exactly those 100 records were touched in the target —
zero duplicates, everything else byte-identical.
"""

from conftest import new_pipeline
from helpers import target_raw_dump


def test_delta_touches_exactly_the_changed_records(small_ws):
    ws, manifest = small_ws
    pipeline = new_pipeline(ws)
    report1 = pipeline.run_full()
    assert report1["ok"] is True

    state = pipeline.state
    source = pipeline.source_crm
    baseline = target_raw_dump(pipeline.target_crm)
    writes_before = pipeline.target_crm.write_log_count()

    quarantined_orgs = set(manifest["expected"]["quarantine"]["company"])
    quarantined_contacts = set(manifest["expected"]["quarantine"]["contact"])
    quarantined_deals = set(manifest["expected"]["quarantine"]["deal"])
    losers = {str(b) for _, b in manifest["duplicate_pairs"]}

    valid_org_ids = [
        o["id"] for o in source.list_records("org") if str(o["id"]) not in quarantined_orgs
    ]
    migrated_person_ids = [
        p["id"] for p in source.list_records("person")
        if str(p["id"]) not in quarantined_contacts and str(p["id"]) not in losers
    ]
    migrated_deal_ids = [
        d["id"] for d in source.list_records("deal") if str(d["id"]) not in quarantined_deals
    ]

    # --- mutate the source: add 50, update 50 ---
    added_person_ids = []
    for k in range(50):
        org_id = valid_org_ids[k % len(valid_org_ids)]
        added_person_ids.append(
            source.add_person(f"Delta Person {k:03d}", f"delta{k:03d}@delta.example.com", org_id)
        )
    updated = []  # (entity_type, source_id)
    for org_id in valid_org_ids[:20]:
        source.update_org(org_id, name=f"{source.get('org', org_id)['name']} (Renamed)")
        updated.append(("company", str(org_id)))
    for person_id in migrated_person_ids[:15]:
        source.update_person(person_id, full_name=f"{source.get('person', person_id)['full_name']} Jr.")
        updated.append(("contact", str(person_id)))
    stage_flip = {"prospect": "negotiation", "negotiation": "won", "won": "lost", "lost": "prospect"}
    for deal_id in migrated_deal_ids[:15]:
        deal = source.get("deal", deal_id)
        source.update_deal(deal_id, amount=deal["amount"] + 1, stage=stage_flip[deal["stage"]])
        updated.append(("deal", str(deal_id)))
    source.commit()
    assert len(added_person_ids) == 50 and len(updated) == 50

    # --- delta run ---
    report2 = pipeline.run_delta()
    assert report2["ok"] is True
    assert report2["delta"]["records_in_scope"] == 100
    assert report2["delta"]["ops"]["created"] == 50
    assert report2["delta"]["ops"]["updated"] == 50

    # Exactly the 100 changed records were touched in the target.
    expected_touched = {state.remap_get(etype, key) for etype, key in updated}
    expected_touched |= {state.remap_get("contact", str(pid)) for pid in added_person_ids}
    assert None not in expected_touched
    new_writes = pipeline.target_crm.write_log_entries(after=writes_before)
    assert len(new_writes) == 100
    assert {w["target_id"] for w in new_writes} == expected_touched

    # New contacts exist, attached to the right accounts; zero duplicates.
    after = target_raw_dump(pipeline.target_crm)
    assert len(after) == len(baseline) + 50
    contacts = pipeline.target.dump("contact")
    for k, person_id in enumerate(added_person_ids):
        tid = state.remap_get("contact", str(person_id))
        org_id = valid_org_ids[k % len(valid_org_ids)]
        assert contacts[tid]["company_target_id"] == state.remap_get("company", str(org_id))

    # Updates landed; everything else is byte-identical to the baseline.
    changed_keys = {key for key in baseline if baseline[key] != after.get(key)}
    assert {tid for _, tid in changed_keys} == {
        state.remap_get(etype, key) for etype, key in updated
    }
    for etype, key in updated:
        tid = state.remap_get(etype, key)
        if etype == "company":
            assert "(Renamed)" in pipeline.target_crm.get_account(tid)["company_name"]
        elif etype == "contact":
            assert pipeline.target_crm.get_contact(tid)["name"].endswith("Jr.")
        else:
            deal = pipeline.source_crm.get("deal", int(key))
            opp = pipeline.target_crm.get_opportunity(tid)
            assert opp["value_usd"] == deal["amount"]
