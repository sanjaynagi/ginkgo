"""The scheduler's wait index, and the graph walk that feeds it.

The whole suite runs with ``GINKGO_SCHEDULER_SELF_CHECK`` set, so every
scheduler cycle of every other test already compares the index with a scan
of every node. These tests cover what that cannot: the safety net itself,
and shapes no other test builds.
"""

from __future__ import annotations

import pytest

from ginkgo import Out, evaluate, file, task
from ginkgo.runtime.evaluator import ConcurrentEvaluator, RootSkippedError
from ginkgo.runtime.graph import TaskGraph


@task()
def step(*, value: int) -> int:
    return value + 1


@task()
def total(*, parts: list[int]) -> int:
    return sum(parts)


@task()
def missing_path() -> str:
    return "does/not/exist.txt"


@task()
def read(*, path: file) -> str:
    return str(path)


@task()
def write(*, output_path: Out[file]) -> file:
    return file(output_path)


@task()
def shout(*, text: str) -> str:
    return text.upper()


def _chain(depth: int):
    expr = step(value=0)
    for _ in range(depth - 1):
        expr = step(value=expr)
    return expr


class TestGraphWalk:
    def test_a_chain_deeper_than_the_recursion_limit_registers(self) -> None:
        graph = TaskGraph.build(_chain(5000))

        assert len(graph.nodes) == 5000
        # The outermost call is reached first and takes id 0; nodes are added
        # dependencies first, so it is the last one in.
        assert list(graph.nodes)[-1] == 0
        assert list(graph.nodes)[0] == 4999

    def test_dependents_are_the_edges_reversed(self) -> None:
        first = step(value=0)
        graph = TaskGraph.build(total(parts=[step(value=first), step(value=first)]))

        first_id = graph.node_id_for(first)
        for node_id, node in graph.nodes.items():
            for dependency_id in node.dependency_ids:
                assert node_id in graph.dependents[dependency_id]
        assert len(graph.dependents[first_id]) == 2

    def test_an_inferred_edge_to_an_earlier_node_is_reported_as_rewired(self) -> None:
        graph = TaskGraph()
        reader = read(path="out/data.txt")
        graph.register(reader)
        reader_id = graph.node_id_for(reader)

        writer = write(output_path="out/data.txt")
        registration = graph.register(writer)

        writer_id = graph.node_id_for(writer)
        assert registration.rewired_node_ids == {reader_id}
        assert graph.nodes[reader_id].dependency_ids == {writer_id}
        assert graph.dependents[writer_id] == {reader_id}


def test_a_long_chain_runs_end_to_end() -> None:
    assert evaluate(_chain(600), jobs=2) == 600


class TestSafetyNet:
    def _evaluator_with_lost_wakeup(self, *, self_check: bool) -> ConcurrentEvaluator:
        evaluator = ConcurrentEvaluator(jobs=1, cores=1)
        evaluator._self_check = self_check
        evaluator.build_graph(step(value=step(value=0)))
        # The first step is due for preparation; forget that it was offered.
        evaluator._waits._preparable.clear()
        evaluator._waits._preparable_ids.clear()
        assert evaluator._waits.pop_preparable() is None
        return evaluator

    def test_work_the_index_lost_is_found_by_a_scan_before_a_deadlock_is_declared(self) -> None:
        evaluator = self._evaluator_with_lost_wakeup(self_check=False)

        assert evaluator._can_make_scheduler_progress()

        offered = evaluator._waits.pop_preparable()
        assert offered is not None and offered.node.dependency_ids == frozenset()

    def test_under_self_check_lost_work_is_an_error(self) -> None:
        evaluator = self._evaluator_with_lost_wakeup(self_check=True)

        with pytest.raises(AssertionError, match="disagrees with a full scan.*preparable"):
            evaluator._can_make_scheduler_progress()

    def test_an_offer_whose_dependencies_are_not_done_is_recounted_not_prepared(self) -> None:
        evaluator = ConcurrentEvaluator(jobs=1, cores=1)
        inner = step(value=0)
        outer = step(value=inner)
        evaluator.build_graph(outer)
        waits = evaluator._waits
        outer_id = evaluator.graph.node_id_for(outer)

        # A counter that ran low offers the outer step too early.
        waits._unmet[outer_id] = 0
        waits._offer_for_preparation(evaluator.task_nodes[outer_id])

        offered = [waits.pop_preparable(), waits.pop_preparable()]
        assert [node.node_id for node in offered if node] == [evaluator.graph.node_id_for(inner)]
        assert waits._unmet[outer_id] == 1

    def test_a_completion_that_is_taken_back_is_counted_back_on(self) -> None:
        evaluator = ConcurrentEvaluator(jobs=1, cores=1)
        inner = step(value=0)
        outer = step(value=inner)
        evaluator.build_graph(outer)
        waits = evaluator._waits
        inner_node = evaluator.task_nodes[evaluator.graph.node_id_for(inner)]
        outer_id = evaluator.graph.node_id_for(outer)
        waits.set_root([inner_node.node_id])

        inner_node.state = "completed"
        assert waits.root_resolved
        assert waits._unmet[outer_id] == 0

        # Reporting the completion failed, and the node was failed after all.
        inner_node.state = "failed"

        assert not waits.root_resolved
        assert waits._unmet[outer_id] == 1
        waits.check()


def test_a_failure_ignored_during_preparation_skips_its_dependents() -> None:
    # The path only turns out not to exist once the task that names it has run.
    evaluator = ConcurrentEvaluator(jobs=1, cores=1, keep_going=True)

    with pytest.raises(RootSkippedError, match="read"):
        evaluator.evaluate(shout(text=read(path=missing_path())))

    states = {node.label: node.state for node in evaluator.task_nodes.values()}
    assert states == {"missing_path": "completed", "read": "failed", "shout": "skipped"}


def test_waiting_ready_tasks_are_not_looked_at_again_each_cycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    looked_at = 0
    footprint = ConcurrentEvaluator._footprint

    def counting(self, node):
        nonlocal looked_at
        looked_at += 1
        return footprint(self, node)

    monkeypatch.setattr(ConcurrentEvaluator, "_footprint", counting)
    width = 300

    assert evaluate(total(parts=[step(value=i) for i in range(width)]), jobs=2) == sum(
        range(1, width + 1)
    )

    # Once on becoming ready and once to hold its resources. Reading every
    # ready task's footprint each cycle would be some 20,000 here.
    assert looked_at <= 3 * (width + 1)
