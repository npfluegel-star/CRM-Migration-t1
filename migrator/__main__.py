"""CLI.

    python -m migrator demo                 # end-to-end demo + report
    python -m migrator migrate  --workspace DIR
    python -m migrator delta    --workspace DIR
    python -m migrator reconcile --workspace DIR

The MIGRATOR_CRASH_AFTER_WRITES environment variable (used by the
resilience tests) hard-kills the process after that many committed
target writes, simulating a mid-load crash.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from pathlib import Path

from .engine.clock import RealClock, SimulatedClock
from .engine.pipeline import Pipeline
from .engine.reconcile import render_text
from .fixtures.generator import FixtureProfile, build_workspace


def _crash_after() -> int | None:
    value = int(os.environ.get("MIGRATOR_CRASH_AFTER_WRITES", "0"))
    return value or None


def _clock(args):
    return RealClock() if args.real_clock else SimulatedClock()


def _demo_profile(args) -> FixtureProfile:
    orgs, persons, deals = args.orgs, args.persons, args.deals
    return FixtureProfile(
        orgs=orgs,
        persons=persons,
        deals=deals,
        unmapped_industry_orgs=max(1, orgs // 125),
        custom_field_orgs=max(1, orgs // 80),
        malformed_email_persons=max(1, persons // 500),
        duplicate_email_pairs=max(1, persons // 400),
        orphan_deals=max(1, deals // 400),
        bad_stage_deals=max(1, deals // 800),
        dup_primary_orgs=2,
        malformed_primary_orgs=1,
        seed=args.seed,
    )


def cmd_demo(args) -> int:
    workspace = Path(args.workspace) if args.workspace else Path(
        tempfile.mkdtemp(prefix="crm-migration-demo-")
    )
    if not (workspace / "source_crm.db").exists():
        profile = _demo_profile(args)
        print(f"generating fixture ({profile.orgs} orgs, {profile.persons} persons, "
              f"{profile.deals} deals, seed={profile.seed}) ...")
        build_workspace(workspace, profile, fail_rate=args.fail_rate, rate_limit=args.rate_limit)
    else:
        print(f"reusing existing workspace {workspace} (idempotent re-run)")
    pipeline = Pipeline(workspace, clock=_clock(args), crash_after_writes=_crash_after())
    print(f"running full migration (fail rate {pipeline.config.fail_rate}, "
          f"rate limit {pipeline.config.rate_limit}/s, "
          f"{'real' if args.real_clock else 'simulated'} clock) ...\n")
    report = pipeline.run_full()
    print(render_text(report))
    print(f"\nworkspace: {workspace}")
    print("run the same command with --workspace pointed here to see an idempotent re-run")
    return 0 if report["ok"] else 1


def cmd_migrate(args) -> int:
    workspace = Path(args.workspace)
    if not (workspace / "source_crm.db").exists():
        print(f"error: {workspace} has no source_crm.db; build a workspace first", file=sys.stderr)
        return 2
    pipeline = Pipeline(workspace, clock=_clock(args), crash_after_writes=_crash_after())
    report = pipeline.run_full()
    print(render_text(report))
    return 0 if report["ok"] else 1


def cmd_delta(args) -> int:
    pipeline = Pipeline(Path(args.workspace), clock=_clock(args), crash_after_writes=_crash_after())
    report = pipeline.run_delta()
    print(render_text(report))
    ops = report["delta"]["ops"]
    print(f"\ndelta scope: {report['delta']['records_in_scope']} changed source records; ops: {ops}")
    return 0 if report["ok"] else 1


def cmd_reconcile(args) -> int:
    pipeline = Pipeline(Path(args.workspace), clock=SimulatedClock())
    report = pipeline.reconcile_only()
    print(render_text(report))
    return 0 if report["ok"] else 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="migrator", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="generate a fixture and run the full pipeline")
    demo.add_argument("--workspace", default=None)
    demo.add_argument("--orgs", type=int, default=5000)
    demo.add_argument("--persons", type=int, default=12000)
    demo.add_argument("--deals", type=int, default=8000)
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--fail-rate", type=float, default=0.15)
    demo.add_argument("--rate-limit", type=float, default=50.0)
    demo.add_argument("--real-clock", action="store_true")
    demo.set_defaults(fn=cmd_demo)

    for name, fn in (("migrate", cmd_migrate), ("delta", cmd_delta), ("reconcile", cmd_reconcile)):
        p = sub.add_parser(name)
        p.add_argument("--workspace", required=True)
        p.add_argument("--real-clock", action="store_true")
        p.set_defaults(fn=fn)

    args = parser.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
