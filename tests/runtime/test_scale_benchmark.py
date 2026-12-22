"""The synthetic scale benchmark, and the loop timings it reads."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from benchmarks.scale.harness import (
    SHAPES,
    ScaleRecord,
    growth_violations,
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


def _timed(*, tasks: int, seconds: float, **fields) -> ScaleRecord:
    return _record(tasks=tasks, seconds=seconds, ms_per_task=seconds / tasks * 1000, **fields)


def test_growth_is_measured_against_the_cost_at_the_size_below() -> None:
    # 10 ms a task at 1,000; the next 3,000 cost 10 ms each, then 8,000 cost 25 ms each.
    linear = [_timed(tasks=1000, seconds=10.0), _timed(tasks=4000, seconds=40.0)]
    grown = _timed(tasks=12_000, seconds=240.0)
    timed_out = _record(tasks=4000, seconds=1200.0, status="timeout", mode="cached")

    assert growth_violations(records=linear, max_growth=1.5) == []
    assert growth_violations(records=[*linear, grown], max_growth=3.0) == []
    assert growth_violations(records=[*linear, grown, timed_out], max_growth=1.5) == [
        "fanout cold at 12,000: each added task cost 25.00 ms, over 1.5x the 10.00 ms "
        "a task cost at 4,000",
        "fanout cached at 4,000: timeout",
    ]


def test_every_shape_runs_cold_then_fully_cached(tmp_path: Path) -> None:
    results_path, _ = run_scale_benchmarks(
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


def test_a_run_that_did_not_succeed_fails_the_benchmark(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from benchmarks.scale import run

    def crashed(**_: Any) -> tuple[Path, list[ScaleRecord]]:
        return tmp_path, [_record(tasks=1000, seconds=1.0, status="crashed")]

    monkeypatch.setattr(run, "run_scale_benchmarks", crashed)
    monkeypatch.setattr(run.sys, "argv", ["run"])

    assert run.main() == 1
    assert "crashed" in capsys.readouterr().err


def test_runs_that_all_succeed_pass_without_a_growth_limit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from benchmarks.scale import run

    def succeeded(**_: Any) -> tuple[Path, list[ScaleRecord]]:
        return tmp_path, [_record(tasks=1000, seconds=1.0)]

    monkeypatch.setattr(run, "run_scale_benchmarks", succeeded)
    monkeypatch.setattr(run.sys, "argv", ["run"])

    assert run.main() == 0
