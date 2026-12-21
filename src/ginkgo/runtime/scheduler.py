"""Task selection policy for constrained concurrent execution."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Iterable

from ortools.sat.python import cp_model


@dataclass(frozen=True)
class SchedulableTask:
    """A ready task candidate for the resource scheduler.

    Parameters
    ----------
    node_id : int
        Internal evaluator node identifier.
    threads : int
        Core footprint for the task.
    memory_gb : int
        Declared memory footprint for the task in GiB.
    gpu : int
        Declared local GPU footprint for the task. Remote-placed tasks
        report 0 — their GPUs are satisfied by the executor.
    priority : int
        Declared scheduling priority. Higher values run first when multiple
        ready tasks contend for the same resources. Default is ``0``.
    concurrency_group : str | None
        Optional named concurrency group. When set, the scheduler will
        respect the corresponding entry in ``available_group_slots`` when
        selecting tasks to dispatch.
    concurrency_group_limit : int | None
        How many tasks of the group may run at once, if it is limited.
    custom : Mapping[str, int]
        User-defined resource demands, constrained per dimension by
        ``custom_budgets``. Dimensions absent from the budgets mapping are
        unconstrained. Unlike the built-in dimensions, custom demands are
        not zeroed for remote-placed tasks — their budgets are run-level.
    """

    node_id: int
    threads: int
    memory_gb: int
    gpu: int = 0
    priority: int = 0
    concurrency_group: str | None = None
    concurrency_group_limit: int | None = None
    custom: Mapping[str, int] = field(default_factory=dict)


@dataclass(kw_only=True)
class ResourceLedger:
    """The run's resource budgets, and what the tasks in flight hold of them.

    A task's footprint is reserved when it is handed to an executor and
    released when that work finishes, so what is free is always known
    without re-adding up the tasks in flight.

    Parameters
    ----------
    jobs : int
        How many tasks may be in flight at once.
    cores : int
        The local core budget.
    memory : int | None
        The local memory budget in GiB, or ``None`` when memory is not
        scheduled.
    gpus : int
        The local GPU budget.
    custom_budgets : Mapping[str, int] | None
        Run-level budgets for user-defined resource dimensions.
    """

    jobs: int
    cores: int
    memory: int | None = None
    gpus: int = 0
    custom_budgets: Mapping[str, int] | None = None
    _held: dict[int, SchedulableTask] = field(default_factory=dict, repr=False)
    _cores: int = field(default=0, repr=False)
    _memory: int = field(default=0, repr=False)
    _gpus: int = field(default=0, repr=False)
    _groups: Counter[str] = field(default_factory=Counter, repr=False)
    _custom: Counter[str] = field(default_factory=Counter, repr=False)

    def reserve(self, task: SchedulableTask) -> None:
        """Hold *task*'s footprint while its work is in flight."""
        if task.node_id in self._held:
            raise RuntimeError(f"node {task.node_id} already holds resources")
        self._held[task.node_id] = task
        self._cores += task.threads
        self._memory += task.memory_gb
        self._gpus += task.gpu
        if task.concurrency_group is not None:
            self._groups[task.concurrency_group] += 1
        self._custom.update(task.custom)

    def release(self, node_id: int) -> None:
        """Give back what the node's finished work held."""
        task = self._held.pop(node_id)
        self._cores -= task.threads
        self._memory -= task.memory_gb
        self._gpus -= task.gpu
        if task.concurrency_group is not None:
            self._groups[task.concurrency_group] -= 1
        self._custom.subtract(task.custom)

    def select(self, ready_tasks: list[SchedulableTask]) -> list[int]:
        """Select the ready tasks to dispatch within what is still free.

        A concurrency group's limit is read from the ready tasks that
        declare it; every task of the group in flight counts against it.
        """
        group_slots = {
            task.concurrency_group: max(
                0, task.concurrency_group_limit - self._groups[task.concurrency_group]
            )
            for task in ready_tasks
            if task.concurrency_group is not None and task.concurrency_group_limit is not None
        }
        custom = (
            None
            if not self.custom_budgets
            else {
                dimension: budget - self._custom[dimension]
                for dimension, budget in self.custom_budgets.items()
            }
        )
        return select_dispatch_subset(
            ready_tasks=ready_tasks,
            jobs=self.jobs - len(self._held),
            cores=self.cores - self._cores,
            memory=None if self.memory is None else self.memory - self._memory,
            gpus=self.gpus - self._gpus,
            available_group_slots=group_slots,
            custom_budgets=custom,
        )


def select_dispatch_subset(
    *,
    ready_tasks: Iterable[SchedulableTask],
    jobs: int,
    cores: int,
    memory: int | None = None,
    gpus: int = 0,
    available_group_slots: dict[str, int] | None = None,
    custom_budgets: Mapping[str, int] | None = None,
) -> list[int]:
    """Select a feasible subset of ready tasks to dispatch.

    The selection is the best one in a strict order of preference:
    dispatch as many tasks as possible; then fill the core budget; then
    prefer higher-priority tasks; then prefer tasks declared earlier.

    Parameters
    ----------
    ready_tasks : Iterable[SchedulableTask]
        Ready tasks to choose from, in declaration order.
    jobs : int
        Maximum number of tasks to dispatch in this cycle.
    cores : int
        Available core budget for this cycle.
    memory : int | None
        Available memory budget in GiB for this cycle, or ``None`` when
        memory-aware scheduling is disabled.
    gpus : int
        Available local GPU budget for this cycle.
    available_group_slots : dict[str, int] | None
        Remaining concurrency-group budgets after accounting for in-flight
        tasks. The scheduler enforces ``sum(selected in group) <= slot``
        for each group present in this mapping.
    custom_budgets : Mapping[str, int] | None
        Remaining budget per user-defined resource dimension after
        accounting for in-flight tasks. The scheduler enforces
        ``sum(selected demand) <= budget`` for each dimension present in
        this mapping; dimensions tasks request but the mapping omits are
        unconstrained.

    Returns
    -------
    list[int]
        The selected task identifiers.
    """
    tasks = list(ready_tasks)
    # Only a missing jobs slot blocks everything. An exhausted core/memory/gpu
    # budget must not short-circuit: remote-placed tasks carry a zero local
    # footprint and stay dispatchable; the constraints handle the rest.
    if jobs <= 0 or not tasks:
        return []

    budget = _Budget(
        jobs=jobs,
        cores=max(0, cores),
        memory=None if memory is None else max(0, memory),
        gpus=max(0, gpus),
        group_slots={
            group: max(0, int(slot)) for group, slot in (available_group_slots or {}).items()
        },
        custom={name: max(0, int(value)) for name, value in (custom_budgets or {}).items()},
    )
    candidates, footprints = _candidates(tasks=tasks, budget=budget)
    if not candidates:
        return []

    # One footprint left: its ranked prefix, already cut to what fits, is the
    # optimum. Otherwise, if every candidate fits at once, so is taking them all.
    if footprints == 1 or len(_take_while_fits(candidates, budget=budget)) == len(candidates):
        return [candidate.task.node_id for candidate in candidates]

    selected = _select_with_cp_sat(candidates=candidates, ready_count=len(tasks), budget=budget)
    if selected is None:
        ranked = sorted(candidates, key=_rank)
        selected = [c.task.node_id for c in _take_while_fits(ranked, budget=budget)]
    return selected


@dataclass(frozen=True, kw_only=True)
class _Budget:
    """What one dispatch cycle may hand out. Every limit is non-negative."""

    jobs: int
    cores: int
    memory: int | None
    gpus: int
    group_slots: Mapping[str, int]
    custom: Mapping[str, int]


@dataclass(frozen=True)
class _Candidate:
    """A ready task that could be dispatched, with its place in declaration order."""

    index: int
    task: SchedulableTask


# What a task asks of every constraint. Two tasks with equal footprints are
# interchangeable as far as feasibility goes.
_Footprint = tuple[int, int, int, str | None, tuple[tuple[str, int], ...]]


def _footprint(task: SchedulableTask) -> _Footprint:
    return (
        task.threads,
        task.memory_gb,
        task.gpu,
        task.concurrency_group,
        tuple(sorted(task.custom.items())),
    )


def _rank(candidate: _Candidate) -> tuple[int, int]:
    """Order candidates best first: higher priority, then declared earlier."""
    return (-candidate.task.priority, candidate.index)


def _most_at_once(footprint: _Footprint, *, budget: _Budget) -> int:
    """Return how many tasks of one footprint the budget could run together."""
    threads, memory_gb, gpu, group, custom = footprint
    limit = budget.jobs
    if threads:
        limit = min(limit, budget.cores // threads)
    if budget.memory is not None and memory_gb:
        limit = min(limit, budget.memory // memory_gb)
    if gpu:
        limit = min(limit, budget.gpus // gpu)
    if group is not None and group in budget.group_slots:
        limit = min(limit, budget.group_slots[group])
    for name, demand in custom:
        if demand and name in budget.custom:
            limit = min(limit, budget.custom[name] // demand)
    return limit


def _candidates(*, tasks: list[SchedulableTask], budget: _Budget) -> tuple[list[_Candidate], int]:
    """Cut the ready set down to the tasks an optimal selection could contain.

    Tasks sharing a footprint differ only in priority and order, so an
    optimal selection takes each footprint's best-ranked members first, and
    never more of them than fit at once. A wide fan-out of identical tasks
    reduces to at most ``jobs`` candidates however many are ready.

    Returns
    -------
    tuple[list[_Candidate], int]
        The candidates in declaration order, and how many footprints they span.
    """
    by_footprint: dict[_Footprint, list[_Candidate]] = {}
    for index, task in enumerate(tasks):
        by_footprint.setdefault(_footprint(task), []).append(_Candidate(index, task))

    kept: list[_Candidate] = []
    footprints = 0
    for footprint, members in by_footprint.items():
        limit = _most_at_once(footprint, budget=budget)
        if limit <= 0:
            continue
        footprints += 1
        if len(members) > limit:
            members = sorted(members, key=_rank)[:limit]
        kept.extend(members)
    kept.sort(key=lambda candidate: candidate.index)
    return kept, footprints


def _take_while_fits(candidates: Iterable[_Candidate], *, budget: _Budget) -> list[_Candidate]:
    """Take each candidate in turn that still fits beside those already taken."""
    taken: list[_Candidate] = []
    cores = memory = gpus = 0
    groups: Counter[str] = Counter()
    custom: Counter[str] = Counter()
    for candidate in candidates:
        task = candidate.task
        if len(taken) >= budget.jobs:
            break
        if cores + task.threads > budget.cores or gpus + task.gpu > budget.gpus:
            continue
        if budget.memory is not None and memory + task.memory_gb > budget.memory:
            continue
        group = task.concurrency_group
        if group in budget.group_slots and groups[group] >= budget.group_slots[group]:
            continue
        if any(
            name in budget.custom and custom[name] + demand > budget.custom[name]
            for name, demand in task.custom.items()
        ):
            continue
        taken.append(candidate)
        cores += task.threads
        memory += task.memory_gb
        gpus += task.gpu
        if group is not None:
            groups[group] += 1
        custom.update(task.custom)
    return taken


# CP-SAT works in 64-bit integers; the objective is kept well inside them.
_MAX_OBJECTIVE = 2**60
# A selection is made on every dispatch, so a model the solver cannot finish
# quickly is not worth waiting for: the ranked fallback is always feasible.
_SOLVER_SECONDS = 1.0


def _select_with_cp_sat(
    *, candidates: list[_Candidate], ready_count: int, budget: _Budget
) -> list[int] | None:
    """Select among candidates of differing footprints with OR-Tools CP-SAT.

    Returns
    -------
    list[int] | None
        The selected task identifiers, or ``None`` when the solver could not
        be used or found nothing in time.
    """
    model = cp_model.CpModel()
    chosen = [model.NewBoolVar(f"task_{c.task.node_id}") for c in candidates]
    tasks = [c.task for c in candidates]

    def total(weights: Iterable[int]) -> Any:
        return sum(weight * var for weight, var in zip(weights, chosen, strict=True))

    model.Add(sum(chosen) <= budget.jobs)
    model.Add(total(task.threads for task in tasks) <= budget.cores)
    if budget.memory is not None:
        model.Add(total(task.memory_gb for task in tasks) <= budget.memory)
    model.Add(total(task.gpu for task in tasks) <= budget.gpus)
    for name, limit in budget.custom.items():
        model.Add(total(task.custom.get(name, 0) for task in tasks) <= limit)
    for group, slot in budget.group_slots.items():
        model.Add(total(int(task.concurrency_group == group) for task in tasks) <= slot)

    # One weighted sum, with each tier's weight larger than everything the
    # tiers below it can add up to, so a lower tier only ever breaks a tie in
    # the one above. Fixed weights do not do that: a tier's reach grows with
    # the ready set, and overtakes the tier above it.
    most = min(budget.jobs, len(candidates))
    lowest_priority = min(task.priority for task in tasks)
    priorities = [task.priority - lowest_priority for task in tasks]
    earliness = [ready_count - c.index for c in candidates]
    priority_weight = most * max(earliness) + 1
    cores_weight = priority_weight * (most * max(priorities) + 1)
    count_weight = cores_weight * (min(budget.cores, sum(t.threads for t in tasks)) + 1)
    if count_weight * (most + 1) >= _MAX_OBJECTIVE:
        return None
    model.Maximize(
        count_weight * sum(chosen)
        + cores_weight * total(task.threads for task in tasks)
        + priority_weight * total(priorities)
        + total(earliness)
    )

    solver = cp_model.CpSolver()
    # CP-SAT otherwise installs its own SIGINT handler for each solve and
    # leaves SIG_DFL behind. The scheduler solves on every dispatch, so that
    # disarmed the run's interrupt handler, and a Ctrl-C landing mid-solve
    # only stopped the solve. Left alone, the interrupt reaches the run.
    solver.parameters.catch_sigint_signal = False
    solver.parameters.max_time_in_seconds = _SOLVER_SECONDS
    if solver.Solve(model) not in {cp_model.OPTIMAL, cp_model.FEASIBLE}:
        return None
    return [task.node_id for task, var in zip(tasks, chosen, strict=True) if solver.Value(var)]
