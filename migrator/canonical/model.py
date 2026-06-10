"""Provider-neutral canonical model.

Source connectors map raw provider records *into* this model; target
connectors map canonical records *out* to their own schema. The engine
only ever operates on canonical records, so adding a provider means
writing one connector, never a new source->target mapping.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

COMPANY = "company"
CONTACT = "contact"
DEAL = "deal"
ENTITY_TYPES = (COMPANY, CONTACT, DEAL)


@dataclass(frozen=True)
class Ref:
    """A reference to another canonical record by its source key."""

    entity_type: str
    source_key: str


@dataclass
class CanonicalRecord:
    entity_type: str
    source_key: str
    fields: dict
    refs: dict = field(default_factory=dict)  # field name -> Ref | None
    flags: list = field(default_factory=list)


@dataclass(frozen=True)
class RefSpec:
    """Declares one relationship edge in the canonical graph.

    ``deferrable`` edges may be created null and patched after both ends
    exist — this is what lets the engine break reference cycles.
    """

    entity_type: str
    field: str
    target_type: str
    required: bool
    deferrable: bool


REF_SPECS = (
    RefSpec(CONTACT, "company", COMPANY, required=True, deferrable=False),
    RefSpec(DEAL, "company", COMPANY, required=True, deferrable=False),
    RefSpec(COMPANY, "primary_contact", CONTACT, required=False, deferrable=True),
)


def ref_specs_for(entity_type: str) -> list[RefSpec]:
    return [s for s in REF_SPECS if s.entity_type == entity_type]


def ref_spec(entity_type: str, field_name: str) -> RefSpec:
    for s in REF_SPECS:
        if s.entity_type == entity_type and s.field == field_name:
            return s
    raise KeyError((entity_type, field_name))


# Canonical picklists. Connectors translate provider values to these.
DEAL_STAGES = ("prospecting", "negotiating", "won", "lost")

EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")


def validate(record: CanonicalRecord) -> list[str]:
    """Canonical-level validation; returns blocking problem reasons."""
    problems = []
    if record.entity_type == CONTACT:
        email = record.fields.get("email") or ""
        if not EMAIL_RE.match(email):
            problems.append("invalid_email")
    if record.entity_type == DEAL:
        if record.fields.get("stage") not in DEAL_STAGES:
            problems.append("unmapped_picklist:stage")
    return problems
