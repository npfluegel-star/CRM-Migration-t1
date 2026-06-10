"""Target connector for MockTargetCRM: canonical -> target schema.

Holds the declarative picklist translation tables for this target.
Values with no entry are reported by ``precheck`` so the map stage can
quarantine the record — the engine never guesses.
"""

from __future__ import annotations

from ...canonical.model import COMPANY, CONTACT, DEAL, CanonicalRecord
from .crm import MockTargetCRM

# Canonical industry -> target vertical. Deliberately not exhaustive:
# industries without a vertical mapping must be quarantined, not guessed.
INDUSTRY_TO_VERTICAL = {
    "software": "Technology",
    "fintech": "Financial Services",
    "healthcare": "Healthcare",
    "retail": "Consumer Goods",
    "manufacturing": "Industrial",
    "logistics": "Logistics",
}

# Canonical deal stage -> target opportunity status.
STAGE_TO_STATUS = {
    "prospecting": "Open",
    "negotiating": "Open",
    "won": "Closed Won",
    "lost": "Closed Lost",
}


class MockTargetConnector:
    def __init__(self, crm: MockTargetCRM):
        self.crm = crm

    def precheck(self, record: CanonicalRecord) -> list[str]:
        reasons = []
        if record.entity_type == COMPANY:
            if record.fields.get("industry") not in INDUSTRY_TO_VERTICAL:
                reasons.append("unmapped_picklist:industry")
        elif record.entity_type == DEAL:
            if record.fields.get("stage") not in STAGE_TO_STATUS:
                reasons.append("unmapped_picklist:stage")
        return reasons

    def create(self, record: CanonicalRecord, resolved_refs: dict) -> str:
        if record.entity_type == COMPANY:
            return self.crm.create_account(
                company_name=record.fields["name"],
                domain=record.fields.get("website"),
                vertical=INDUSTRY_TO_VERTICAL[record.fields["industry"]],
            )
        if record.entity_type == CONTACT:
            return self.crm.create_contact(
                name=record.fields["name"],
                email_address=record.fields["email"],
                account_id=resolved_refs["company"],
            )
        if record.entity_type == DEAL:
            return self.crm.create_opportunity(
                name=record.fields["title"],
                value_usd=record.fields.get("amount"),
                status=STAGE_TO_STATUS[record.fields["stage"]],
                account_id=resolved_refs["company"],
            )
        raise ValueError(f"unknown entity type: {record.entity_type}")

    def update(self, target_id: str, record: CanonicalRecord, resolved_refs: dict) -> None:
        if record.entity_type == COMPANY:
            # primary_contact_id is deliberately not touched here; deferred
            # references are owned by the patch phase.
            self.crm.update_account(
                target_id,
                company_name=record.fields["name"],
                domain=record.fields.get("website"),
                vertical=INDUSTRY_TO_VERTICAL[record.fields["industry"]],
            )
        elif record.entity_type == CONTACT:
            self.crm.update_contact(
                target_id,
                name=record.fields["name"],
                email_address=record.fields["email"],
                account_id=resolved_refs["company"],
            )
        elif record.entity_type == DEAL:
            self.crm.update_opportunity(
                target_id,
                name=record.fields["title"],
                value_usd=record.fields.get("amount"),
                status=STAGE_TO_STATUS[record.fields["stage"]],
                account_id=resolved_refs["company"],
            )
        else:
            raise ValueError(f"unknown entity type: {record.entity_type}")

    def find_existing(self, record: CanonicalRecord, resolved_refs: dict) -> str | None:
        if record.entity_type == COMPANY:
            row = self.crm.find_account(record.fields["name"], record.fields.get("website"))
        elif record.entity_type == CONTACT:
            row = self.crm.find_contact_by_email(record.fields["email"])
        elif record.entity_type == DEAL:
            row = self.crm.find_opportunity(record.fields["title"], resolved_refs["company"])
        else:
            raise ValueError(f"unknown entity type: {record.entity_type}")
        return row["id"] if row else None

    def patch_ref(self, entity_type: str, target_id: str, field: str, ref_target_id: str | None) -> None:
        if (entity_type, field) != (COMPANY, "primary_contact"):
            raise ValueError(f"unsupported patch: {entity_type}.{field}")
        self.crm.update_account(target_id, primary_contact_id=ref_target_id)

    def counts(self) -> dict:
        raw = self.crm.counts()
        return {
            COMPANY: raw["accounts"],
            CONTACT: raw["contacts"],
            DEAL: raw["opportunities"],
        }

    def dump(self, entity_type: str) -> dict:
        if entity_type == COMPANY:
            return {
                r["id"]: {
                    "name": r["company_name"],
                    "domain": r["domain"],
                    "vertical": r["vertical"],
                    "primary_contact_target_id": r["primary_contact_id"],
                }
                for r in self.crm.list_accounts()
            }
        if entity_type == CONTACT:
            return {
                r["id"]: {
                    "name": r["name"],
                    "email": r["email_address"],
                    "company_target_id": r["account_id"],
                }
                for r in self.crm.list_contacts()
            }
        if entity_type == DEAL:
            return {
                r["id"]: {
                    "title": r["name"],
                    "value": r["value_usd"],
                    "status": r["status"],
                    "company_target_id": r["account_id"],
                }
                for r in self.crm.list_opportunities()
            }
        raise ValueError(f"unknown entity type: {entity_type}")
