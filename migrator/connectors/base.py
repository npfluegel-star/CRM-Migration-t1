"""Connector protocols.

To add a new CRM you implement one of these against the canonical model
(plus a declarative mapping config) — the engine never changes.
"""

from __future__ import annotations

from typing import Iterator, Protocol, Sequence

from ..canonical.model import CanonicalRecord
from ..engine.mapping import EntityMap


class SourceConnector(Protocol):
    def entity_maps(self) -> Sequence[EntityMap]:
        """Declarative raw->canonical mapping config, one per object type."""
        ...

    def extract_all(self) -> Iterator[tuple[str, str, dict]]:
        """Yield (source_object_type, source_id, raw_payload) for everything."""
        ...

    def extract_since(self, watermark: int) -> Iterator[tuple[str, str, dict]]:
        """Yield records created/updated after ``watermark`` (delta mode)."""
        ...

    def current_watermark(self) -> int:
        ...


class TargetConnector(Protocol):
    def precheck(self, record: CanonicalRecord) -> list[str]:
        """Blocking reasons why this canonical record cannot be expressed
        in the target (e.g. unmapped picklist value). Never guesses."""
        ...

    def find_existing(self, record: CanonicalRecord, resolved_refs: dict) -> str | None:
        """Natural-key lookup used for crash recovery and dedup resolution."""
        ...

    def create(self, record: CanonicalRecord, resolved_refs: dict) -> str:
        """Create in the target; returns the target-assigned id."""
        ...

    def update(self, target_id: str, record: CanonicalRecord, resolved_refs: dict) -> None:
        ...

    def patch_ref(self, entity_type: str, target_id: str, field: str, ref_target_id: str | None) -> None:
        """Apply a deferred (cycle-breaking) reference after both ends exist."""
        ...

    def counts(self) -> dict[str, int]:
        """Record counts per canonical entity type."""
        ...

    def dump(self, entity_type: str) -> dict[str, dict]:
        """Normalized target rows keyed by target id, for reconciliation."""
        ...
