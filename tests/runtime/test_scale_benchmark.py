"""The synthetic scale benchmark, and the loop timings it reads."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from benchmarks.scale.harness import (
    SHAPES,
    ScaleRecord,
    marginal_ms_per_task,
    run_scale_benchmarks,
)
from ginkgo.runtime import loop_timings
from ginkgo.runtime.loop_timings import LoopTimings


def test_nested_loop_phases_are_not_counted_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = iter([0.0, 1.0, 4.0, 6.0])
    monkeypatch.setattr(loop_timings.time, "perf_counter", lambda: next(clock))
    timings = LoopTimings()

    with timings.phase("dispatch"):
        with timings.phase("select"):
            pass

    # One second before the nested phase, two after it; the three inside are its own.
    assert timings.totals() == {"dispatch": 3.0, "select": 3.0}


def _record(*, tasks: int, seconds: float, **fields) -> ScaleRecord:
    values: dict[str, Any] = {"shape": "fanout", "mode": "cold", "status": "succeeded", **fields}
    return ScaleRecord(
        **values, requested_tasks=tasks, task_count=tasks, wall_seconds=seconds, jobs=8
    )


def test_marginal_cost_compares_against_the_next_size_down() -> None:
    small = _record(tasks=1000, seconds=3.0)
    middle = _record(tasks=2000, seconds=5.0)
    large = _record(tasks=4000, seconds=13.0)
    other_shape = _record(tasks=3000, seconds=1.0, shape="pipeline")
    failed = _record(tasks=3000, seconds=1.0, status="timeout")
    records = [small, middle, large, other_shape, failed]

    assert marginal_ms_per_task(record=small, records=records) is None
    assert marginal_ms_per_task(record=middle, records=records) == pytest.approx(2.0)
    assert marginal_ms_per_task(record=large, records=records) == pytest.approx(4.0)
    assert marginal_ms_per_task(record=failed, records=records) is None


def test_every_shape_runs_cold_then_fully_cached(tmp_path: Path) -> None:
    results_path = run_scale_benchmarks(
        shapes=list(SHAPES),
        sizes=[41],
        modes=["cold", "cached"],
        jobs=4,
        results_root=tmp_path / "results",
        workspace_root=tmp_path / "workspaces",
    )

    records = json.loads(results_path.read_text(encoding="utf-8"))["records"]
    assert [(r["shape"], r["mode"]) for r in records] == [
        (shape, mode) for shape in SHAPES for mode in ("cold", "cached")
    ]
    for record in records:
        assert record["status"] == "succeeded", record
        # Each shape rounds the requested size down to what it can build.
        assert 38 <= record["task_count"] <= 41
        assert record["loop_seconds"]["prepare"] >= 0
        cached = record["cached_task_count"]
        assert cached == (record["task_count"] if record["mode"] == "cached" else 0)
    assert not any((tmp_path / "workspaces").iterdir())
