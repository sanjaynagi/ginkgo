"""CLI entry point for the synthetic scale benchmark."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

from benchmarks.scale.harness import (
    MODES,
    REPO_ROOT,
    SHAPES,
    growth_violations,
    run_scale_benchmarks,
)


def main() -> int:
    """Run the scale benchmark CLI."""
    argv = sys.argv[1:]
    if argv[:1] == ["--"]:
        argv = argv[1:]
    args = _build_parser().parse_args(argv)
    _, records = run_scale_benchmarks(
        shapes=args.shapes,
        sizes=args.sizes,
        modes=args.modes,
        jobs=args.jobs,
        results_root=args.results_root,
        workspace_root=args.workspace_root,
        timeout=args.timeout,
        keep_workspaces=args.keep_workspaces,
    )
    # Timings are reported, not gated, unless a growth limit is given. A run
    # that did not succeed is a failure either way: it measured nothing.
    failures = [
        f"{record.shape} at {record.requested_tasks:,} tasks ({record.mode}): {record.status}"
        for record in records
        if record.status != "succeeded"
    ]
    if args.max_growth is not None:
        failures = growth_violations(records=records, max_growth=args.max_growth)
    for failure in failures:
        print(f"FAIL {failure}", file=sys.stderr)
    return 1 if failures else 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run Ginkgo's synthetic scale benchmark.")
    parser.add_argument("--shapes", nargs="+", choices=SHAPES, default=list(SHAPES))
    parser.add_argument(
        "--sizes",
        nargs="+",
        type=int,
        default=[1000, 4000],
        help="Approximate task counts to build each shape at.",
    )
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--jobs", type=int, default=8, help="Job and core budget for each run.")
    parser.add_argument(
        "--timeout", type=float, default=None, help="Seconds after which a run is abandoned."
    )
    parser.add_argument(
        "--max-growth",
        type=float,
        default=None,
        help=(
            "Fail when a task added over the next size down costs more than this many "
            "times what a task cost at that size, or when a run does not succeed."
        ),
    )
    parser.add_argument("--results-root", type=Path, default=Path("benchmarks/results/scale"))
    parser.add_argument(
        "--workspace-root",
        type=Path,
        default=REPO_ROOT / ".ginkgo" / "benchmarks" / "scale",
        help="Where each run's project is built. Put it on fast local disk.",
    )
    parser.add_argument(
        "--keep-workspaces",
        action="store_true",
        help="Leave each run's project, ledger and logs in place afterwards.",
    )
    return parser


if __name__ == "__main__":
    raise SystemExit(main())
