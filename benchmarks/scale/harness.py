"""Run the synthetic scale benchmark and report cost per task."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time
from typing import Any

from rich.console import Console
from rich.table import Table

import ginkgo.query as ginkgo_query
from ginkgo.runtime.run_summary import RunSummary
from ginkgo.workspace_layout import WorkspaceLayout

REPO_ROOT = Path(__file__).resolve().parents[2]
FLOWS_ROOT = Path(__file__).resolve().parent / "flows"
SHAPES = tuple(sorted(path.stem for path in FLOWS_ROOT.glob("*.py")))
MODES = ("cold", "cached")
TASKS_ENV = "GINKGO_SCALE_TASKS"
_LOOP_PREFIX = "scheduler_"
# Wide enough for every loop phase; a log file has no terminal width to fit.
_REPORT_WIDTH = 160


@dataclass(frozen=True, kw_only=True)
class ScaleRecord:
    """One run of one shape at one size.

    Parameters
    ----------
    shape : str
        Graph shape, the name of a module under ``flows/``.
    requested_tasks : int
        The size asked for; the shape rounds it to what it can build.
    mode : str
        ``cold`` for an empty workspace, ``cached`` for the run after it.
    status : str
        The run's recorded status, or ``timeout`` / ``crashed`` when it left none.
    wall_seconds : float
        End-to-end time of the ``ginkgo run`` process, start-up included.
    task_count : int
        Tasks the run recorded.
    cached_task_count : int
        Tasks served from cache.
    ms_per_task : float | None
        ``wall_seconds`` over ``task_count``.
    peak_rss_mib : float | None
        Peak resident memory of the run's process tree, as the run sampled it.
    loop_seconds : dict[str, float]
        Scheduler-thread time by loop phase, from the run's ``scheduler_*`` timings.
    run_seconds : dict[str, float]
        The run's other recorded timings.
    task_phase_seconds : dict[str, float]
        Per-task phase timings, summed over every task.
    """

    shape: str
    requested_tasks: int
    mode: str
    status: str
    wall_seconds: float
    jobs: int
    task_count: int = 0
    cached_task_count: int = 0
    ms_per_task: float | None = None
    peak_rss_mib: float | None = None
    loop_seconds: dict[str, float] = field(default_factory=dict)
    run_seconds: dict[str, float] = field(default_factory=dict)
    task_phase_seconds: dict[str, float] = field(default_factory=dict)
    run_id: str | None = None


def run_scale_benchmarks(
    *,
    shapes: list[str],
    sizes: list[int],
    modes: list[str],
    jobs: int,
    results_root: Path,
    workspace_root: Path,
    timeout: float | None = None,
    keep_workspaces: bool = False,
) -> tuple[Path, list[ScaleRecord]]:
    """Run every shape at every size and write the records as JSON.

    Each shape and size gets a fresh workspace. The cold run comes first and
    the cached run reuses its workspace, so ``cached`` without ``cold`` in
    *modes* still pays for an unrecorded cold run.

    Returns
    -------
    tuple[Path, list[ScaleRecord]]
        The written results file, and the records in it.
    """
    records: list[ScaleRecord] = []
    for shape in shapes:
        for size in sorted(sizes):
            workspace = _fresh_workspace(root=workspace_root, shape=shape, size=size)
            cold = _run_once(
                workspace=workspace,
                shape=shape,
                size=size,
                mode="cold",
                jobs=jobs,
                timeout=timeout,
            )
            if "cold" in modes:
                records.append(cold)
                _print_progress(cold)
            # A cold run that did not finish leaves no cache worth measuring.
            if "cached" in modes and cold.status == "succeeded":
                cached = _run_once(
                    workspace=workspace,
                    shape=shape,
                    size=size,
                    mode="cached",
                    jobs=jobs,
                    timeout=timeout,
                )
                records.append(cached)
                _print_progress(cached)
            if not keep_workspaces:
                shutil.rmtree(workspace, ignore_errors=True)

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "records": [asdict(record) for record in records],
    }
    text = json.dumps(payload, indent=2, sort_keys=True)
    results_path = results_root / timestamp / "results.json"
    results_path.parent.mkdir(parents=True, exist_ok=True)
    results_path.write_text(text, encoding="utf-8")
    (results_root / "latest.json").write_text(text, encoding="utf-8")

    console = Console(file=sys.stdout, force_terminal=False, no_color=True, width=_REPORT_WIDTH)
    console.print(render_summary(records=records))
    console.print(render_loop_breakdown(records=records))
    return results_path, records


def _fresh_workspace(*, root: Path, shape: str, size: int) -> Path:
    """Create an empty project holding one shape's flow."""
    workspace = root / f"{shape}-{size}"
    if workspace.exists():
        shutil.rmtree(workspace)
    workspace.mkdir(parents=True)
    shutil.copyfile(FLOWS_ROOT / f"{shape}.py", workspace / "flow.py")
    return workspace


def _run_once(
    *, workspace: Path, shape: str, size: int, mode: str, jobs: int, timeout: float | None
) -> ScaleRecord:
    """Run the workspace's flow in its own process and read back what it recorded.

    A separate process keeps one run's memory and start-up out of the next,
    and makes the wall time what a user of the CLI would see.
    """
    argv = [sys.executable, "-m", "ginkgo.cli", "run", "flow.py"]
    argv += ["--jobs", str(jobs), "--cores", str(jobs)]
    started = time.perf_counter()
    with (workspace / f"{mode}.log").open("w", encoding="utf-8") as log:
        try:
            completed = subprocess.run(
                argv,
                cwd=workspace,
                env={**os.environ, TASKS_ENV: str(size)},
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=timeout,
                check=False,
            )
            fallback_status = "crashed" if completed.returncode != 0 else "succeeded"
        except subprocess.TimeoutExpired:
            fallback_status = "timeout"
    wall_seconds = time.perf_counter() - started

    base: dict[str, Any] = {
        "shape": shape,
        "requested_tasks": size,
        "mode": mode,
        "wall_seconds": round(wall_seconds, 3),
        "jobs": jobs,
    }
    summary = _latest_run(workspace=workspace) if fallback_status != "timeout" else None
    if summary is None:
        return ScaleRecord(**base, status=fallback_status)
    return _record_from_summary(base=base, summary=summary, wall_seconds=wall_seconds)


def _latest_run(*, workspace: Path) -> RunSummary | None:
    """Return the most recent run the workspace's ledger holds, if any."""
    layout = WorkspaceLayout(root=workspace / ".ginkgo")
    try:
        with ginkgo_query.open(layout) as store:
            run_id = store.latest_run_id()
            return None if run_id is None else store.run(run_id)
    except Exception:  # noqa: BLE001 - a run that crashed early may leave no ledger
        return None


def _record_from_summary(
    *, base: dict[str, Any], summary: RunSummary, wall_seconds: float
) -> ScaleRecord:
    """Fold a finished run's ledger record into a benchmark record."""
    task_count = sum(summary.task_counts().values())
    timings = {key: float(value) for key, value in summary.timings.items()}
    task_phases: dict[str, float] = {}
    for task in summary.tasks:
        for phase, seconds in task.timings.items():
            task_phases[phase] = task_phases.get(phase, 0.0) + float(seconds)
    peak_rss = (summary.resources.get("peak") or {}).get("rss_bytes")
    return ScaleRecord(
        **base,
        status=summary.status,
        task_count=task_count,
        cached_task_count=summary.task_counts().get("cached", 0),
        ms_per_task=round(wall_seconds / task_count * 1000, 3) if task_count else None,
        peak_rss_mib=None if peak_rss is None else round(peak_rss / 2**20, 1),
        loop_seconds={
            key.removeprefix(_LOOP_PREFIX).removesuffix("_seconds"): round(value, 3)
            for key, value in timings.items()
            if key.startswith(_LOOP_PREFIX)
        },
        run_seconds={
            key: round(value, 3)
            for key, value in timings.items()
            if not key.startswith(_LOOP_PREFIX)
        },
        task_phase_seconds={key: round(value, 3) for key, value in sorted(task_phases.items())},
        run_id=summary.run_id,
    )


def marginal_ms_per_task(*, record: ScaleRecord, records: list[ScaleRecord]) -> float | None:
    """Return what each task added over the next size down cost, in milliseconds.

    Start-up is paid once whatever the size, so it cancels out of the
    difference. A figure that holds steady as the size grows is linear
    scaling; one that climbs is overhead growing with the graph.
    """
    smaller = [
        peer
        for peer in records
        if (peer.shape, peer.mode) == (record.shape, record.mode)
        and peer.status == "succeeded"
        and 0 < peer.task_count < record.task_count
    ]
    if not smaller or record.status != "succeeded":
        return None
    previous = max(smaller, key=lambda peer: peer.task_count)
    added_tasks = record.task_count - previous.task_count
    return (record.wall_seconds - previous.wall_seconds) / added_tasks * 1000


def growth_violations(*, records: list[ScaleRecord], max_growth: float) -> list[str]:
    """Return a message for each run whose cost per task grew with the graph.

    A run passes when each task it added over the next size down cost no more
    than *max_growth* times what a task cost at that smaller size. Both sides
    come from the same machine minutes apart, so the comparison holds on a
    slow or noisy runner where a fixed budget in milliseconds would not. The
    smaller size's figure includes start-up, which only loosens the bound.

    A run that did not succeed is a violation too: it has no cost to compare.
    """
    violations = []
    for record in records:
        name = f"{record.shape} {record.mode} at {record.task_count or record.requested_tasks:,}"
        if record.status != "succeeded":
            violations.append(f"{name}: {record.status}")
            continue
        marginal = marginal_ms_per_task(record=record, records=records)
        if marginal is None:
            continue
        smaller = max(
            (
                peer
                for peer in records
                if (peer.shape, peer.mode, peer.status) == (record.shape, record.mode, "succeeded")
                and 0 < peer.task_count < record.task_count
            ),
            key=lambda peer: peer.task_count,
        )
        assert smaller.ms_per_task is not None
        if marginal > max_growth * smaller.ms_per_task:
            violations.append(
                f"{name}: each added task cost {marginal:.2f} ms, over {max_growth:g}x the "
                f"{smaller.ms_per_task:.2f} ms a task cost at {smaller.task_count:,}"
            )
    return violations


def render_summary(*, records: list[ScaleRecord]) -> Table:
    """Return the headline table: wall time, cost per task, and how it grows."""
    table = Table(title="Scale benchmark")
    for name in ("shape", "mode", "status"):
        table.add_column(name)
    for name in ("tasks", "wall s", "ms/task", "marginal ms/task", "peak RSS MiB"):
        table.add_column(name, justify="right")
    for record in records:
        marginal = marginal_ms_per_task(record=record, records=records)
        table.add_row(
            record.shape,
            record.mode,
            record.status,
            f"{record.task_count or record.requested_tasks:,}",
            f"{record.wall_seconds:,.1f}",
            _cell(record.ms_per_task, "{:.2f}"),
            _cell(marginal, "{:.2f}"),
            _cell(record.peak_rss_mib, "{:,.0f}"),
        )
    return table


def render_loop_breakdown(*, records: list[ScaleRecord]) -> Table:
    """Return scheduler-thread time by loop phase, in milliseconds per task."""
    phases = sorted({phase for record in records for phase in record.loop_seconds})
    table = Table(title="Scheduler loop, ms per task")
    for name in ("shape", "mode"):
        table.add_column(name)
    table.add_column("tasks", justify="right")
    for phase in phases:
        table.add_column(phase, justify="right")
    for record in records:
        if not record.task_count or not record.loop_seconds:
            continue
        table.add_row(
            record.shape,
            record.mode,
            f"{record.task_count:,}",
            *(
                f"{record.loop_seconds.get(phase, 0.0) / record.task_count * 1000:.2f}"
                for phase in phases
            ),
        )
    return table


def _cell(value: float | None, template: str) -> str:
    return "—" if value is None else template.format(value)


def _print_progress(record: ScaleRecord) -> None:
    """Report one finished run as it happens; a large sweep takes a long time."""
    print(
        f"{record.shape} {record.requested_tasks:,} {record.mode}: "
        f"{record.status} in {record.wall_seconds:.1f}s",
        file=sys.stderr,
        flush=True,
    )
