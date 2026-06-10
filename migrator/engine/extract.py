"""Extract stage: land raw source records in staging before any transform.

Re-running later stages never requires re-hitting the source — they read
from staging. Extraction itself is idempotent (INSERT OR REPLACE keyed by
source identity).
"""

from __future__ import annotations


def run_extract(state, source, run_id, since=None) -> set:
    """Pull from the source connector (full, or changes after ``since``)
    into staging. Returns the set of (source_type, source_id) staged."""
    rows = source.extract_all() if since is None else source.extract_since(since)
    scope = set()
    for source_type, source_id, payload in rows:
        state.stage_raw(source_type, source_id, payload, run_id)
        scope.add((source_type, source_id))
        if len(scope) % 500 == 0:
            state.commit()
    state.commit()
    return scope
