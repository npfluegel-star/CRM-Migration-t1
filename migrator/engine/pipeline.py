"""Pipeline orchestration: wires a workspace (three SQLite databases),
the connectors, and the stages together.

A workspace directory contains:
    source_crm.db   - the mock source provider's own state
    target_crm.db   - the mock target provider's own state
    engine.db       - staging, canonical store, ledger, remap, quarantine
    config.json     - fault-injection / rate-limit settings for the run
    manifest.json   - fixture landmine manifest (written by the generator)

Re-running a full migration on the same workspace is the resume path:
every stage is idempotent, so an interrupted run is finished simply by
running it again.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path

from ..connectors.mock_source.connector import MockSourceConnector
from ..connectors.mock_source.crm import MockSourceCRM
from ..connectors.mock_target.connector import MockTargetConnector
from ..connectors.mock_target.crm import MockTargetCRM
from .clock import Clock, SimulatedClock
from .delta import run_delta
from .extract import run_extract
from .load import Loader
from .mapping import run_map
from .reconcile import run_reconcile
from .resolve import plan_patches
from .state import EngineState


@dataclass
class WorkspaceConfig:
    fail_rate: float = 0.15
    rate_limit: float = 50.0
    target_seed: int = 20260610

    def save(self, workspace):
        Path(workspace).mkdir(parents=True, exist_ok=True)
        (Path(workspace) / "config.json").write_text(json.dumps(asdict(self), indent=2))

    @classmethod
    def load(cls, workspace) -> "WorkspaceConfig":
        path = Path(workspace) / "config.json"
        if path.exists():
            return cls(**json.loads(path.read_text()))
        return cls()


class Pipeline:
    def __init__(self, workspace, clock: Clock | None = None,
                 config: WorkspaceConfig | None = None,
                 crash_after_writes: int | None = None):
        self.workspace = Path(workspace)
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.config = config or WorkspaceConfig.load(self.workspace)
        self.clock = clock or SimulatedClock()
        self.state = EngineState(self.workspace / "engine.db")
        self.source_crm = MockSourceCRM(self.workspace / "source_crm.db")
        self.source = MockSourceConnector(self.source_crm)
        self.target_crm = MockTargetCRM(
            self.workspace / "target_crm.db",
            clock=self.clock,
            fail_rate=self.config.fail_rate,
            rate_limit=self.config.rate_limit,
            seed=self.config.target_seed,
            crash_after_writes=crash_after_writes,
        )
        self.target = MockTargetConnector(self.target_crm)

    def run_full(self) -> dict:
        run_id = f"full-{uuid.uuid4().hex[:8]}"
        watermark = self.source.current_watermark()
        self.state.run_start(run_id, "full")
        run_extract(self.state, self.source, run_id)
        canonical_scope = run_map(self.state, self.source, self.target, run_id)
        plan_patches(self.state, canonical_scope)
        loader = Loader(self.state, self.target, self.clock, run_id)
        loader.run()
        loader.patch_phase()
        report = run_reconcile(self.state, self.source, self.target, self.workspace)
        self.state.run_finish(run_id, watermark)
        report["load_ops"] = dict(loader.counters)
        return report

    def run_delta(self) -> dict:
        return run_delta(self)

    def reconcile_only(self) -> dict:
        return run_reconcile(self.state, self.source, self.target, self.workspace)
