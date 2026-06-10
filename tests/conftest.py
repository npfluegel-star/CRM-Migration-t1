import pytest

from migrator.engine.clock import SimulatedClock
from migrator.engine.pipeline import Pipeline
from migrator.fixtures.generator import FixtureProfile, build_workspace

# Small but fully mined fixture profile so the suite stays fast.
SMALL = FixtureProfile(
    orgs=60,
    persons=150,
    deals=100,
    unmapped_industry_orgs=4,
    custom_field_orgs=8,
    malformed_email_persons=5,
    duplicate_email_pairs=6,
    orphan_deals=5,
    bad_stage_deals=2,
    dup_primary_orgs=2,
    malformed_primary_orgs=1,
    seed=1234,
)


@pytest.fixture
def small_ws(tmp_path):
    ws = tmp_path / "ws"
    manifest = build_workspace(ws, SMALL, fail_rate=0.15)
    return ws, manifest


def new_pipeline(ws, **kwargs):
    return Pipeline(ws, clock=SimulatedClock(), **kwargs)
