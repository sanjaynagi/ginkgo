"""Dispatch selection under cores, memory, GPUs, groups, custom budgets and priority."""

from __future__ import annotations

import itertools
import random
import time

import pytest

from ginkgo import evaluate, task
from ginkgo.core.task import TaskDef
from ginkgo.runtime import scheduler
from ginkgo.runtime.scheduler import (
    ReadyQueue,
    ResourceLedger,
    SchedulableTask,
    select_dispatch_subset,
)
from tests._vw_support import peaks


def _task(node_id: int, **fields) -> SchedulableTask:
    return SchedulableTask(
        node_id=node_id, threads=fields.pop("threads", 1), memory_gb=0, **fields
    )


def _queue(*tasks: SchedulableTask) -> ReadyQueue:
    ready = ReadyQueue()
    for order, queued in enumerate(tasks):
        ready.add(queued, order=order)
    return ready


class TestSelectDispatchSubset:
    def test_priority_breaks_ties_but_never_beats_task_count(self) -> None:
        ready = [
            _task(1, threads=2),
            _task(2, threads=2, priority=10),
            _task(3, threads=2, priority=5),
        ]
        assert sorted(select_dispatch_subset(ready_tasks=ready, jobs=4, cores=4)) == [2, 3]

        # {2, 3} runs two tasks; the high-priority 4-core task alone runs one.
        ready = [_task(1, threads=4, priority=100), _task(2), _task(3)]
        assert sorted(select_dispatch_subset(ready_tasks=ready, jobs=4, cores=4)) == [2, 3]

    @pytest.mark.parametrize(
        ("grouped", "options", "expected_grouped"),
        [
            ({"concurrency_group": "g"}, {"available_group_slots": {"g": 1}}, 1),
            ({"concurrency_group": "g"}, {"available_group_slots": {"g": 0}}, 0),
            ({"custom": {"api_calls": 2}}, {"custom_budgets": {"api_calls": 4}}, 2),
            ({"custom": {"api_calls": 1}}, {"custom_budgets": {"api_calls": 0}}, 0),
            ({"custom": {"api_calls": 2}}, {}, 3),
        ],
        ids=["group-cap", "group-exhausted", "budget-cap", "budget-exhausted", "unbudgeted"],
    )
    def test_a_limit_caps_only_the_tasks_it_names(
        self, grouped, options, expected_grouped
    ) -> None:
        ready = [_task(i, **grouped) for i in range(3)] + [_task(10), _task(11)]

        selected = select_dispatch_subset(ready_tasks=ready, jobs=10, cores=10, **options)

        assert len([n for n in selected if n < 10]) == expected_grouped
        assert {10, 11} <= set(selected)

    def test_independent_custom_dimensions_constrain_separately(self) -> None:
        ready = [
            _task(1, custom={"api_calls": 1, "db": 1}),
            _task(2, custom={"api_calls": 1}),
            _task(3, custom={"db": 1}),
        ]
        selected = select_dispatch_subset(
            ready_tasks=ready, jobs=10, cores=10, custom_budgets={"api_calls": 1, "db": 1}
        )
        # Task 1 consumes both budgets; the count-maximizing choice is 2 and 3.
        assert sorted(selected) == [2, 3]


def _feasible(chosen: list[SchedulableTask], *, jobs, cores, memory, gpus, slots, budgets) -> bool:
    groups = [t.concurrency_group for t in chosen]
    return (
        len(chosen) <= jobs
        and sum(t.threads for t in chosen) <= cores
        and (memory is None or sum(t.memory_gb for t in chosen) <= memory)
        and sum(t.gpu for t in chosen) <= gpus
        and all(groups.count(group) <= slot for group, slot in slots.items())
        and all(
            sum(t.custom.get(name, 0) for t in chosen) <= budget
            for name, budget in budgets.items()
        )
    )


def _preference(ready: list[SchedulableTask], chosen_ids) -> tuple[int, int, int, int]:
    """Score a selection by the documented order: count, cores, priority, earliness."""
    chosen = [(index, t) for index, t in enumerate(ready) if t.node_id in set(chosen_ids)]
    return (
        len(chosen),
        sum(t.threads for _, t in chosen),
        sum(t.priority for _, t in chosen),
        sum(len(ready) - index for index, _ in chosen),
    )


class TestSelectionIsOptimal:
    def test_selection_matches_exhaustive_search(self) -> None:
        rng = random.Random(0)
        for _ in range(300):
            ready = [
                SchedulableTask(
                    node_id=i,
                    threads=rng.choice([0, 1, 1, 2, 4]),
                    memory_gb=rng.choice([0, 0, 2]),
                    gpu=rng.choice([0, 0, 0, 1]),
                    priority=rng.choice([0, 0, -3, 5]),
                    concurrency_group=rng.choice([None, None, "g"]),
                    custom={"api": 1} if rng.random() < 0.25 else {},
                )
                for i in range(rng.randint(1, 8))
            ]
            limits = {
                "jobs": rng.randint(1, 5),
                "cores": rng.randint(0, 8),
                "memory": rng.choice([None, rng.randint(0, 6)]),
                "gpus": rng.randint(0, 2),
            }
            slots = {"g": rng.randint(0, 2)} if rng.random() < 0.6 else {}
            budgets = {"api": rng.randint(0, 2)} if rng.random() < 0.6 else {}

            selected = select_dispatch_subset(
                ready_tasks=ready, **limits, available_group_slots=slots, custom_budgets=budgets
            )

            chosen = [t for t in ready if t.node_id in selected]
            assert _feasible(chosen, **limits, slots=slots, budgets=budgets)
            best = max(
                _preference(ready, [t.node_id for t in subset])
                for size in range(len(ready) + 1)
                for subset in itertools.combinations(ready, size)
                if _feasible(list(subset), **limits, slots=slots, budgets=budgets)
            )
            assert _preference(ready, selected) == best

    @pytest.mark.parametrize("ready_count", [50, 151, 5000])
    def test_priority_outranks_declaration_order_at_any_ready_set_size(
        self, ready_count: int
    ) -> None:
        # Mixed footprints keep the solver in play; the high-priority tasks come last.
        ready = [_task(i, threads=1 + i % 2) for i in range(ready_count)]
        ready += [_task(ready_count, priority=1), _task(ready_count + 1, threads=2, priority=1)]

        selected = select_dispatch_subset(ready_tasks=ready, jobs=2, cores=3)

        assert sorted(selected) == [ready_count, ready_count + 1]

    def test_a_uniform_fan_out_is_selected_without_the_solver(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler, "_select_with_cp_sat", None)
        ready = [_task(i) for i in range(20_000)]
        ready[12_345] = _task(12_345, priority=7)

        selected = select_dispatch_subset(ready_tasks=ready, jobs=4, cores=3)

        assert selected == [0, 1, 12_345]

    def test_the_solver_sees_only_what_an_optimal_selection_could_contain(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: list[int] = []
        solve = scheduler._select_with_cp_sat

        def spy(*, candidates, **kwargs):
            seen.append(len(candidates))
            return solve(candidates=candidates, **kwargs)

        monkeypatch.setattr(scheduler, "_select_with_cp_sat", spy)
        ready = [_task(i, threads=1 + i % 3) for i in range(9_000)]

        selected = select_dispatch_subset(ready_tasks=ready, jobs=6, cores=8)

        assert len(selected) == 6
        # Three footprints, of which 6, 4 and 2 tasks could run at once.
        assert seen == [12]

    def test_without_a_solver_answer_the_best_ranked_tasks_that_fit_are_taken(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler, "_select_with_cp_sat", lambda **kwargs: None)
        ready = [_task(1, threads=3), _task(2, threads=2, priority=5), _task(3, threads=2)]

        assert select_dispatch_subset(ready_tasks=ready, jobs=4, cores=4) == [2, 3]

    def test_an_objective_too_large_for_the_solver_is_declined(self) -> None:
        ready = [_task(i, threads=1 + i % 2, priority=1000 * (i % 2)) for i in range(4000)]

        selected = scheduler._select_with_cp_sat(
            candidates=[scheduler._Candidate(i, t) for i, t in enumerate(ready)],
            budget=scheduler._Budget(
                jobs=2000, cores=10**6, memory=None, gpus=0, group_slots={}, custom={}
            ),
        )

        assert selected is None

    def test_a_huge_ready_set_with_a_wide_priority_spread_still_fills_the_budget(self) -> None:
        # The weights once scaled with the whole ready set, which put this
        # past what the solver takes; the fallback then started a quarter.
        ready = [_task(i, threads=4, priority=1000) for i in range(50_000)]
        ready += [_task(50_000 + i, priority=-1000) for i in range(50_000)]

        selected = select_dispatch_subset(ready_tasks=ready, jobs=400, cores=400)

        assert len(selected) == 400

    def test_without_the_solver_as_many_tasks_as_fit_are_still_started(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler, "_select_with_cp_sat", lambda **_: None)
        ready = [_task(0, threads=4, priority=10), *(_task(i) for i in range(1, 5))]

        assert sorted(select_dispatch_subset(ready_tasks=ready, jobs=4, cores=4)) == [1, 2, 3, 4]

    def test_without_the_solver_rank_decides_between_equal_counts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler, "_select_with_cp_sat", lambda **_: None)
        ready = [_task(0, threads=2), _task(1, threads=3, priority=5), _task(2, threads=2)]

        assert select_dispatch_subset(ready_tasks=ready, jobs=1, cores=4) == [1]


class TestResourceLedger:
    def test_held_cores_and_jobs_are_not_offered_until_released(self) -> None:
        ledger = ResourceLedger(jobs=2, cores=4)
        ledger.reserve(_task(1, threads=2))

        assert ledger.select(_queue(_task(2, threads=3))) == []
        assert ledger.select(_queue(_task(3), _task(4))) == [3]  # two cores free, one job slot
        ledger.release(1)
        assert ledger.select(_queue(_task(2, threads=3))) == [2]

    def test_held_groups_budgets_memory_and_gpus_count(self) -> None:
        ledger = ResourceLedger(jobs=8, cores=8, memory=4, gpus=1, custom_budgets={"api": 3})
        ledger.reserve(_task(1, concurrency_group="db", concurrency_group_limit=2))
        ledger.reserve(
            SchedulableTask(node_id=2, threads=1, memory_gb=3, gpu=1, custom={"api": 2})
        )

        ready = _queue(
            _task(3, concurrency_group="db", concurrency_group_limit=2),
            _task(4, concurrency_group="db", concurrency_group_limit=2),
            _task(5, custom={"api": 2}),
            SchedulableTask(node_id=6, threads=1, memory_gb=2),
            SchedulableTask(node_id=7, threads=1, memory_gb=0, gpu=1),
            SchedulableTask(node_id=8, threads=1, memory_gb=1),
        )
        assert sorted(ledger.select(ready)) == [3, 8]
        # What was selected has left the queue; the rest is still waiting.
        assert len(ready) == 4 and 3 not in ready and 4 in ready

    def test_a_full_ledger_leaves_the_queue_alone(self) -> None:
        ledger = ResourceLedger(jobs=1, cores=4)
        ledger.reserve(_task(1))
        ready = _queue(_task(2), _task(3))

        assert ledger.select(ready) == []
        assert len(ready) == 2

    def test_a_node_cannot_hold_twice(self) -> None:
        ledger = ResourceLedger(jobs=8, cores=8)
        ledger.reserve(_task(1))

        with pytest.raises(RuntimeError, match="already holds"):
            ledger.reserve(_task(1))


class TestReadyQueue:
    def test_selections_drain_the_queue_in_rank_order(self) -> None:
        ledger = ResourceLedger(jobs=2, cores=2)
        ready = _queue(_task(1), _task(2), _task(3, priority=4), _task(4), _task(5))

        drained = []
        while ready:
            selected = ledger.select(ready)
            drained.append(selected)
            for node_id in selected:
                assert node_id not in ready

        assert drained == [[1, 3], [2, 4], [5]]

    def test_a_discarded_task_is_never_offered_even_if_queued_again(self) -> None:
        ledger = ResourceLedger(jobs=1, cores=8)
        ready = _queue(_task(1), _task(2), _task(3))
        ready.discard(1)
        ready.discard(2)
        ready.discard(99)  # never queued
        # Task 2 comes back later, at a lower rank than it first had.
        ready.add(_task(2), order=7)

        assert len(ready) == 2 and 1 not in ready
        assert ledger.select(ready) == [3]
        assert ledger.select(ready) == [2]
        assert ledger.select(ready) == [] and len(ready) == 0

    def test_a_task_queued_again_with_a_new_footprint_uses_the_new_one(self) -> None:
        ledger = ResourceLedger(jobs=4, cores=2)
        ready = _queue(_task(1, threads=1))
        ready.discard(1)
        ready.add(_task(1, threads=4), order=0)

        assert ledger.select(ready) == []
        assert len(ready) == 1

    def test_unselected_candidates_stay_queued_across_solver_selections(self) -> None:
        ledger = ResourceLedger(jobs=2, cores=3)
        tasks = [_task(i, threads=1 + i % 2) for i in range(40)]
        ready = _queue(*tasks)

        seen: list[int] = []
        while ready:
            selected = ledger.select(ready)
            assert selected, "a queue with runnable tasks must offer some"
            assert sum(tasks[i].threads for i in selected) <= 3
            seen.extend(selected)

        assert sorted(seen) == list(range(40))

    def test_a_task_that_cannot_fit_does_not_hide_those_that_can(self) -> None:
        ledger = ResourceLedger(jobs=4, cores=2)
        ready = _queue(_task(1, threads=8), _task(2), _task(3))

        assert sorted(ledger.select(ready)) == [2, 3]
        assert ledger.select(ready) == [] and 1 in ready

    def test_the_latest_declared_group_limit_applies(self) -> None:
        ledger = ResourceLedger(jobs=8, cores=8)
        ready = _queue(
            *[_task(i, concurrency_group="g", concurrency_group_limit=2) for i in range(5)]
        )

        first = ledger.select(ready)
        assert first == [0, 1]
        for node_id in first:
            ledger.reserve(_task(node_id, concurrency_group="g", concurrency_group_limit=2))
        assert ledger.select(ready) == []
        ledger.release(0)
        assert ledger.select(ready) == [2]


@pytest.mark.parametrize(
    ("priority", "error", "match"),
    [(10_000, ValueError, "priority must be in range"), (1.5, TypeError, "must be an integer")],
)
def test_task_priority_is_validated(priority, error, match) -> None:
    with pytest.raises(error, match=match):
        TaskDef(fn=lambda: 0, priority=priority)


# ----- End to end: the evaluator honours the limits --------------------------


@task()
def _interval(item: str) -> dict[str, float]:
    started = time.perf_counter()
    time.sleep(0.1)
    return {"start": started, "end": time.perf_counter()}


@task(resources={"api_calls": 1})
def _api_interval(item: str) -> dict[str, float]:
    started = time.perf_counter()
    time.sleep(0.1)
    return {"start": started, "end": time.perf_counter()}


def test_max_concurrent_serializes_a_mapped_fan_out() -> None:
    records = evaluate(_interval().map(item=list("abcd"), max_concurrent=1), jobs=4, cores=4)

    assert len(records) == 4
    assert peaks(records)["tasks"] == 1


def test_a_custom_budget_serializes_contending_tasks() -> None:
    records = evaluate(
        _api_interval().map(item=list("abcd")), jobs=4, cores=4, resource_budgets={"api_calls": 1}
    )

    assert len(records) == 4
    assert peaks(records)["tasks"] == 1


def test_max_concurrent_must_be_positive() -> None:
    with pytest.raises(ValueError, match="max_concurrent must be at least 1"):
        _interval().map(item=["a"], max_concurrent=0)


@task(resources={"api_calls": 4})
def _hungry() -> int:
    return 1


@task(threads=4)
def _wide() -> int:
    return 1


@pytest.mark.parametrize(
    ("expr", "options", "match"),
    [
        (_hungry, {"resource_budgets": {"api_calls": 2}}, "requires 4 api_calls but only 2"),
        (_wide, {"cores": 1}, "requires 4 cores but only 1 are available"),
    ],
)
def test_a_task_over_a_run_budget_fails_fast(expr, options, match) -> None:
    with pytest.raises(ValueError, match=match):
        evaluate(expr(), jobs=1, **options)
