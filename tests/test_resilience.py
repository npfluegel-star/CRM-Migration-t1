"""Acceptance 4 — Resilience.

With fault injection on, hard-kill the migration mid-load (os._exit
after N committed target writes — i.e. *after* the target committed a
record but before the engine's ledger saw it, the worst possible
moment), then resume. The final state must be identical to an
uninterrupted run: no duplicates, no missing records.
"""

import os
import subprocess
import sys
from pathlib import Path

from conftest import SMALL
from helpers import target_projection

from migrator.connectors.mock_target.crm import MockTargetCRM
from migrator.engine.clock import SimulatedClock
from migrator.fixtures.generator import build_workspace

REPO_ROOT = Path(__file__).resolve().parents[1]


def run_cli(workspace, *args, env_extra=None):
    env = dict(os.environ)
    env.update(env_extra or {})
    return subprocess.run(
        [sys.executable, "-m", "migrator", *args, "--workspace", str(workspace)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


def test_crash_mid_load_then_resume_matches_uninterrupted_run(tmp_path):
    control_ws = tmp_path / "control"
    crashy_ws = tmp_path / "crashy"
    build_workspace(control_ws, SMALL, fail_rate=0.15)
    build_workspace(crashy_ws, SMALL, fail_rate=0.15)

    control = run_cli(control_ws, "migrate")
    assert control.returncode == 0, control.stdout + control.stderr

    # Kill the process twice, at different points mid-load.
    crash1 = run_cli(crashy_ws, "migrate", env_extra={"MIGRATOR_CRASH_AFTER_WRITES": "23"})
    assert crash1.returncode == 137
    crash2 = run_cli(crashy_ws, "migrate", env_extra={"MIGRATOR_CRASH_AFTER_WRITES": "61"})
    assert crash2.returncode == 137

    # Confirm the crashes really happened mid-load: target is incomplete.
    partial = MockTargetCRM(crashy_ws / "target_crm.db", clock=SimulatedClock(), fail_rate=0)
    partial_counts = partial.counts()
    full_counts = MockTargetCRM(control_ws / "target_crm.db", clock=SimulatedClock(), fail_rate=0).counts()
    assert sum(partial_counts.values()) < sum(full_counts.values())

    # Resume: just run the migration again.
    resumed = run_cli(crashy_ws, "migrate")
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr

    # Final state identical to the uninterrupted run (compared by natural
    # keys, since the target assigns different UUIDs in each workspace).
    proj_control = target_projection(
        MockTargetCRM(control_ws / "target_crm.db", clock=SimulatedClock(), fail_rate=0)
    )
    proj_crashy = target_projection(
        MockTargetCRM(crashy_ws / "target_crm.db", clock=SimulatedClock(), fail_rate=0)
    )
    assert proj_crashy == proj_control
