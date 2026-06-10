"""Source connector for MockSourceCRM: raw extraction + the declarative
raw->canonical mapping config."""

from __future__ import annotations

from ...canonical.model import COMPANY, CONTACT, DEAL
from ...engine.mapping import EntityMap, FieldMap, RefMap
from .crm import MockSourceCRM

# Source picklist -> canonical picklist. Values absent here are flagged
# by the map stage, never guessed.
STAGE_TO_CANONICAL = {
    "prospect": "prospecting",
    "negotiation": "negotiating",
    "won": "won",
    "lost": "lost",
}

ENTITY_MAPS = (
    EntityMap(
        source_type="org",
        canonical_type=COMPANY,
        fields=(
            FieldMap("name", "name"),
            FieldMap("website", "website"),
            FieldMap("industry", "industry"),
        ),
        refs=(RefMap("primary_contact_person_id", "primary_contact", CONTACT),),
        custom_fields_key="custom_fields",
    ),
    EntityMap(
        source_type="person",
        canonical_type=CONTACT,
        fields=(
            FieldMap("full_name", "name"),
            FieldMap("email", "email"),
        ),
        refs=(RefMap("employer_org_id", "company", COMPANY),),
    ),
    EntityMap(
        source_type="deal",
        canonical_type=DEAL,
        fields=(
            FieldMap("title", "title"),
            FieldMap("amount", "amount"),
            FieldMap("stage", "stage", translate=STAGE_TO_CANONICAL),
        ),
        refs=(RefMap("org_id", "company", COMPANY),),
    ),
)

_OBJECT_ORDER = ("org", "person", "deal")


class MockSourceConnector:
    def __init__(self, crm: MockSourceCRM):
        self.crm = crm

    def entity_maps(self):
        return ENTITY_MAPS

    def extract_all(self):
        for obj_type in _OBJECT_ORDER:
            for row in self.crm.list_records(obj_type):
                yield obj_type, str(row["id"]), row

    def extract_since(self, watermark: int):
        for obj_type in _OBJECT_ORDER:
            for row in self.crm.records_since(obj_type, watermark):
                yield obj_type, str(row["id"]), row

    def current_watermark(self) -> int:
        return self.crm.max_seq()
