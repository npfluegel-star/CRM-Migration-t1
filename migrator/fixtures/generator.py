"""Deterministic fixture generator with seeded landmines.

Produces N source records and plants, deterministically per seed:

- a reference cycle between every Org and its primary-contact Person
- duplicate Persons sharing an email (including primaries, to exercise
  merge-redirected cycle patches)
- malformed emails that fail validation (including one Org's primary)
- orphan Deals referencing a non-existent Org
- Orgs with an industry that has no target vertical mapping
- custom fields on some Orgs that have no target home

Returns a manifest describing exactly which records were mined and what
the engine is expected to do with each, so the acceptance tests assert
exact outcomes instead of vibes.
"""

from __future__ import annotations

import json
import random
from dataclasses import asdict, dataclass
from pathlib import Path

from ..connectors.mock_target.connector import INDUSTRY_TO_VERTICAL
from ..engine.pipeline import WorkspaceConfig

VALID_INDUSTRIES = sorted(INDUSTRY_TO_VERTICAL)
UNMAPPED_INDUSTRIES = ("alpaca grooming", "submarine racing", "artisanal beige")
SOURCE_STAGES = ("prospect", "negotiation", "won", "lost")
UNMAPPED_STAGE = "evaluation"


@dataclass
class FixtureProfile:
    orgs: int = 5000
    persons: int = 12000
    deals: int = 8000
    unmapped_industry_orgs: int = 40
    custom_field_orgs: int = 60
    malformed_email_persons: int = 25
    duplicate_email_pairs: int = 30
    orphan_deals: int = 20
    bad_stage_deals: int = 10
    dup_primary_orgs: int = 2
    malformed_primary_orgs: int = 1
    seed: int = 42

    def check(self):
        if self.persons < self.orgs:
            raise ValueError("need at least one person per org (primary contacts)")
        specials = self.malformed_primary_orgs + 2 * self.dup_primary_orgs
        if self.orgs - self.unmapped_industry_orgs < max(self.custom_field_orgs, specials):
            raise ValueError("not enough valid orgs for the requested landmines")


def generate(crm, profile: FixtureProfile) -> dict:
    profile.check()
    rng = random.Random(profile.seed)
    n_orgs, n_persons, n_deals = profile.orgs, profile.persons, profile.deals

    # --- choose org-level landmines (indices 0..n_orgs-1) ---
    q_org_idx = set(rng.sample(range(n_orgs), profile.unmapped_industry_orgs))
    valid_org_idx = [i for i in range(n_orgs) if i not in q_org_idx]
    custom_idx = set(rng.sample(valid_org_idx, profile.custom_field_orgs))
    specials = rng.sample(valid_org_idx, profile.malformed_primary_orgs + 2 * profile.dup_primary_orgs)
    malformed_primary_idx = set(specials[: profile.malformed_primary_orgs])
    dup_primary_pairs = []  # (survivor_org_idx, loser_org_idx), survivor < loser
    rest = specials[profile.malformed_primary_orgs:]
    for k in range(0, len(rest), 2):
        a, b = sorted(rest[k : k + 2])
        dup_primary_pairs.append((a, b))

    # --- orgs (primary contact set later: the person doesn't exist yet,
    #     which is exactly how the cycle exists in real legacy data) ---
    org_ids = []
    for i in range(n_orgs):
        industry = (
            UNMAPPED_INDUSTRIES[i % len(UNMAPPED_INDUSTRIES)]
            if i in q_org_idx
            else VALID_INDUSTRIES[i % len(VALID_INDUSTRIES)]
        )
        custom = (
            {"fax_machine_count": rng.randint(0, 4), "legacy_crm_id": f"LC-{i:06d}"}
            if i in custom_idx
            else None
        )
        org_ids.append(
            crm.add_org(f"Org {i:05d}", f"org{i:05d}.example.com", industry, None, custom)
        )
        if i % 500 == 499:
            crm.commit()

    # --- persons; person j (j < n_orgs) is the primary contact of org j ---
    person_ids = []
    person_org_idx = []
    for j in range(n_persons):
        org_i = j if j < n_orgs else rng.randrange(n_orgs)
        person_ids.append(
            crm.add_person(
                f"Person {j:05d}", f"person{j:05d}@org{org_i:05d}.example.com", org_ids[org_i]
            )
        )
        person_org_idx.append(org_i)
        if j % 500 == 499:
            crm.commit()

    # close the cycle: every org points back at its primary person
    for i in range(n_orgs):
        crm.update_org(org_ids[i], primary_contact_person_id=person_ids[i])
        if i % 500 == 499:
            crm.commit()
    crm.commit()

    # --- person-level landmines: only non-primary persons at valid orgs
    #     are eligible, so landmine categories stay disjoint ---
    eligible = [
        j for j in range(n_orgs, n_persons) if person_org_idx[j] not in q_org_idx
    ]
    rng.shuffle(eligible)
    malformed_j = set(eligible[: profile.malformed_email_persons])
    pool = eligible[
        profile.malformed_email_persons :
        profile.malformed_email_persons + 2 * profile.duplicate_email_pairs
    ]
    malformed_j |= malformed_primary_idx  # primary of these orgs (person j == org idx)
    for j in sorted(malformed_j):
        crm.update_person(person_ids[j], email=f"not-an-email-{j}")

    dup_pairs = []  # (survivor_j, loser_j); lower index loads first and survives
    for k in range(0, len(pool), 2):
        a, b = sorted(pool[k : k + 2])
        crm.update_person(
            person_ids[b], email=f"person{a:05d}@org{person_org_idx[a]:05d}.example.com"
        )
        dup_pairs.append((a, b))
    for a_org, b_org in dup_primary_pairs:
        crm.update_person(
            person_ids[b_org], email=f"person{a_org:05d}@org{a_org:05d}.example.com"
        )
        dup_pairs.append((a_org, b_org))
    crm.commit()

    # --- deals; the tail of the range is orphaned on purpose ---
    deal_ids = []
    deal_org_idx = []  # org index, or None for orphans
    n_orphans = profile.orphan_deals
    for d in range(n_deals):
        if d >= n_deals - n_orphans:
            org_ref = 90_000_000 + d  # no such org
            deal_org_idx.append(None)
        else:
            org_i = d % n_orgs
            org_ref = org_ids[org_i]
            deal_org_idx.append(org_i)
        deal_ids.append(
            crm.add_deal(
                f"Deal {d:05d}",
                round(rng.uniform(1_000, 750_000), 2),
                SOURCE_STAGES[d % len(SOURCE_STAGES)],
                org_ref,
            )
        )
        if d % 500 == 499:
            crm.commit()
    bad_stage_candidates = [
        d for d in range(n_deals) if deal_org_idx[d] is not None and deal_org_idx[d] not in q_org_idx
    ]
    bad_stage_d = set(rng.sample(bad_stage_candidates, profile.bad_stage_deals))
    for d in sorted(bad_stage_d):
        crm.update_deal(deal_ids[d], stage=UNMAPPED_STAGE)
    crm.commit()

    # --- expected outcomes ---
    loser_j = {b for _, b in dup_pairs}
    survivor_of = {b: a for a, b in dup_pairs}
    cascade_person_j = {j for j in range(n_persons) if person_org_idx[j] in q_org_idx}
    cascade_deal_d = {
        d for d in range(n_deals)
        if deal_org_idx[d] is not None and deal_org_idx[d] in q_org_idx and d not in bad_stage_d
    }
    orphan_d = {d for d in range(n_deals) if deal_org_idx[d] is None}

    expected_quarantine = {"company": {}, "contact": {}, "deal": {}}
    for i in sorted(q_org_idx):
        expected_quarantine["company"][str(org_ids[i])] = "unmapped_picklist:industry"
    for j in sorted(malformed_j):
        expected_quarantine["contact"][str(person_ids[j])] = "invalid_email"
    for j in sorted(cascade_person_j - malformed_j):
        expected_quarantine["contact"][str(person_ids[j])] = "parent_quarantined"
    for d in sorted(bad_stage_d):
        expected_quarantine["deal"][str(deal_ids[d])] = "unmapped_picklist:stage"
    for d in sorted(cascade_deal_d):
        expected_quarantine["deal"][str(deal_ids[d])] = "parent_quarantined"
    for d in sorted(orphan_d):
        expected_quarantine["deal"][str(deal_ids[d])] = "missing_reference"

    quarantined_persons = cascade_person_j | malformed_j
    expected_contacts = n_persons - len(quarantined_persons) - len(loser_j)
    expected_accounts = n_orgs - len(q_org_idx)
    expected_opportunities = n_deals - len(orphan_d) - len(cascade_deal_d) - len(bad_stage_d)

    # what each valid org's account.primary_contact must point at, post-merge
    expected_patches = {}
    for i in valid_org_idx:
        if i in malformed_primary_idx:
            expected_patches[str(org_ids[i])] = None  # patch must be skipped + flagged
        elif i in loser_j:
            expected_patches[str(org_ids[i])] = str(person_ids[survivor_of[i]])
        else:
            expected_patches[str(org_ids[i])] = str(person_ids[i])

    return {
        "profile": asdict(profile),
        "counts": {"orgs": n_orgs, "persons": n_persons, "deals": n_deals},
        "unmapped_industry_orgs": sorted(org_ids[i] for i in q_org_idx),
        "custom_field_orgs": sorted(org_ids[i] for i in custom_idx),
        "malformed_email_persons": sorted(person_ids[j] for j in malformed_j),
        "cascade_quarantined_persons": sorted(person_ids[j] for j in cascade_person_j - malformed_j),
        "duplicate_pairs": sorted([person_ids[a], person_ids[b]] for a, b in dup_pairs),
        "orphan_deals": sorted(deal_ids[d] for d in orphan_d),
        "bad_stage_deals": sorted(deal_ids[d] for d in bad_stage_d),
        "cascade_quarantined_deals": sorted(deal_ids[d] for d in cascade_deal_d),
        "expected": {
            "accounts": expected_accounts,
            "contacts": expected_contacts,
            "opportunities": expected_opportunities,
            "quarantine": expected_quarantine,
            "patches": expected_patches,
        },
    }


def build_workspace(workspace, profile: FixtureProfile,
                    fail_rate: float = 0.15, rate_limit: float = 50.0,
                    target_seed: int = 20260610) -> dict:
    """Create a ready-to-migrate workspace: config, seeded source CRM,
    and the landmine manifest. Importing here avoids a hard dependency
    from the engine on fixtures."""
    from ..connectors.mock_source.crm import MockSourceCRM

    workspace = Path(workspace)
    workspace.mkdir(parents=True, exist_ok=True)
    WorkspaceConfig(fail_rate=fail_rate, rate_limit=rate_limit, target_seed=target_seed).save(workspace)
    crm = MockSourceCRM(workspace / "source_crm.db")
    manifest = generate(crm, profile)
    (workspace / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
