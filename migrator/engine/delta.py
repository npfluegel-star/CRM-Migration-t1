"""Delta stage: migrate only what changed since the last completed run.

The source's monotonic change sequence is captured as a watermark when a
run finishes; delta extraction asks for everything after it. Changed
records that already exist in the target (per the remap table) become
updates; brand-new ones go through the normal create path — so a delta
run creates zero duplicates by construction.
"""

from __future__ import annotations

import uuid

from .extract import run_extract
from .load import Loader
from .mapping import run_map
from .reconcile import run_reconcile
from .resolve import plan_patches


def run_delta(pipeline) -> dict:
    state = pipeline.state
    previous = state.last_watermark()
    if previous is None:
        raise RuntimeError("no completed full migration; run a full migrate before delta")
    # Captured before extraction so changes landing mid-run are not lost —
    # they will be re-extracted by the next delta.
    new_watermark = pipeline.source.current_watermark()
    run_id = f"delta-{uuid.uuid4().hex[:8]}"
    state.run_start(run_id, "delta")

    scope = run_extract(state, pipeline.source, run_id, since=previous)
    canonical_scope = run_map(state, pipeline.source, pipeline.target, run_id, scope=scope)
    plan_patches(state, canonical_scope)
    loader = Loader(state, pipeline.target, pipeline.clock, run_id)
    loader.run(scope=canonical_scope, delta=True)
    loader.patch_phase()
    report = run_reconcile(state, pipeline.source, pipeline.target, pipeline.workspace)
    state.run_finish(run_id, new_watermark)
    report["delta"] = {"records_in_scope": len(scope), "ops": dict(loader.counters)}
    return report
