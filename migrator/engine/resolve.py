"""Resolve stage: dependency-ordered loading and cycle breaking.

Creation order is a topological sort of the canonical relationship graph
using only non-deferrable edges. Deferrable edges (the Org <-> Person
cycle) are planned as patches: the record is created with the reference
null, then patched after both ends exist.
"""

from __future__ import annotations

from ..canonical.model import ENTITY_TYPES, REF_SPECS


def creation_order() -> list[str]:
    deps = {t: set() for t in ENTITY_TYPES}
    for spec in REF_SPECS:
        if not spec.deferrable:
            deps[spec.entity_type].add(spec.target_type)
    order = []
    remaining = dict(deps)
    while remaining:
        ready = sorted(t for t, d in remaining.items() if not (d - set(order)))
        if not ready:
            raise RuntimeError(
                f"reference cycle among {sorted(remaining)} with no deferrable edge to break it"
            )
        order.extend(ready)
        for t in ready:
            del remaining[t]
    return order


def plan_patches(state, canonical_scope=None):
    """Record pending patches for every deferrable reference in scope."""
    for spec in REF_SPECS:
        if not spec.deferrable:
            continue
        records = state.canonical_records(
            entity_type=spec.entity_type, status="ok", scope=canonical_scope
        )
        for record in records:
            ref = record.refs.get(spec.field)
            state.patch_put(
                spec.entity_type,
                record.source_key,
                spec.field,
                None if ref is None else ref.source_key,
            )
    state.commit()
