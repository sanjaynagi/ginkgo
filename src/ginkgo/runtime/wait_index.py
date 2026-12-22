"""Which nodes the scheduler loop has something to do with, kept up to date.

The loop used to find its work by scanning every node on every cycle. This
index is told when a node changes state or the graph gains nodes or edges,
and answers the loop's questions from what changed.

Its counters are hints, not the record. A node it offers is checked against
the nodes' actual states before the loop acts on it, so a counter that runs
low costs a recount and nothing else. One that runs high would hide work,
which is what :meth:`WaitIndex.rebuild` and :meth:`WaitIndex.check` are for.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping
import heapq
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ginkgo.runtime.evaluator import NodeRun
    from ginkgo.runtime.graph import TaskGraph

_BLOCKING_STATES = frozenset({"failed", "skipped"})
_TERMINAL_STATES = frozenset({"completed", "failed", "skipped"})
_IN_FLIGHT_STATES = frozenset({"staging", "running", "running_shell"})


class WaitIndex:
    """What each node waits on, and which nodes are due the loop's attention.

    Parameters
    ----------
    nodes : Mapping[int, NodeRun]
        The evaluator's run state, by node id. Read, never changed.
    graph : TaskGraph
        The graph whose edges the nodes wait along.
    """

    def __init__(self, *, nodes: Mapping[int, NodeRun], graph: TaskGraph) -> None:
        self._nodes = nodes
        self._graph = graph
        self.ready: dict[int, NodeRun] = {}
        """Nodes prepared and waiting for resources."""
        self.waiting_retry: dict[int, NodeRun] = {}
        """Nodes between attempts, waiting out a retry delay."""
        self._order: dict[int, int] = {}
        self._unmet: dict[int, int] = {}
        self._preparable: list[tuple[int, int]] = []
        self._preparable_ids: set[int] = set()
        self._dynamic_unmet: dict[int, int] = {}
        self._dynamic_waiters: dict[int, set[int]] = {}
        self._finalizable: set[int] = set()
        self._possibly_blocked: deque[int] = deque()
        self._root_ids: frozenset[int] = frozenset()
        self._root_unmet: set[int] = set()

    # What the evaluator tells the index ---------------------------------

    def add(self, node_ids: Iterable[int]) -> None:
        """Start tracking newly registered nodes, which must all have run state."""
        node_ids = list(node_ids)
        for node_id in node_ids:
            self._order[node_id] = len(self._order)
        for node_id in node_ids:
            self.rewire(node_id)

    def rewire(self, node_id: int) -> None:
        """Recount what a node waits on, after it was added or given a new edge."""
        node = self._nodes[node_id]
        dependencies = [self._nodes[dep_id] for dep_id in node.node.dependency_ids]
        self._unmet[node_id] = sum(dep.state != "completed" for dep in dependencies)
        if any(dep.state in _BLOCKING_STATES for dep in dependencies):
            self._possibly_blocked.append(node_id)
        self._offer_for_preparation(node)

    def wait_on_dynamic(self, node: NodeRun) -> None:
        """Track a node that now waits on the tasks its body returned."""
        unmet = 0
        blocked = False
        for dep_id in node.dynamic_dependency_ids:
            state = self._nodes[dep_id].state
            if state != "completed":
                unmet += 1
                self._dynamic_waiters.setdefault(dep_id, set()).add(node.node_id)
            blocked = blocked or state in _BLOCKING_STATES
        self._dynamic_unmet[node.node_id] = unmet
        if unmet == 0:
            self._finalizable.add(node.node_id)
        if blocked:
            self._possibly_blocked.append(node.node_id)

    def set_root(self, node_ids: Iterable[int]) -> None:
        """Name the nodes the workflow's result is made of."""
        self._root_ids = frozenset(node_ids)
        self._root_unmet = {
            node_id for node_id in self._root_ids if self._nodes[node_id].state != "completed"
        }

    def state_changed(self, node: NodeRun, previous: str) -> None:
        """Record that *node* left the *previous* state for its current one."""
        node_id = node.node_id
        state = node.state
        if previous == "completed" and state != "completed":
            # Completion is counted off everything that waited on the node,
            # and nothing here counts it back on. It is only undone when
            # reporting the completion itself failed, so start again from
            # the nodes' states.
            self.rebuild()
            return
        if previous == "ready":
            self.ready.pop(node_id, None)
        elif previous == "waiting_retry":
            self.waiting_retry.pop(node_id, None)

        if state == "ready":
            self.ready[node_id] = node
        elif state == "waiting_retry":
            self.waiting_retry[node_id] = node
        elif state == "pending":
            self._offer_for_preparation(node)
        elif state == "completed":
            self._completed(node_id)
        elif state in _BLOCKING_STATES:
            self._possibly_blocked.extend(self._graph.dependents.get(node_id, ()))
            self._possibly_blocked.extend(self._dynamic_waiters.get(node_id, ()))

    def _completed(self, node_id: int) -> None:
        """Count one finished node off everything that was waiting on it."""
        self._root_unmet.discard(node_id)
        for dependent_id in self._graph.dependents.get(node_id, ()):
            if dependent_id not in self._unmet:
                continue
            self._unmet[dependent_id] -= 1
            self._offer_for_preparation(self._nodes[dependent_id])
        for waiter_id in self._dynamic_waiters.pop(node_id, ()):
            unmet = self._dynamic_unmet.get(waiter_id, 0) - 1
            self._dynamic_unmet[waiter_id] = unmet
            if unmet <= 0:
                self._finalizable.add(waiter_id)

    def _offer_for_preparation(self, node: NodeRun) -> None:
        node_id = node.node_id
        if (
            node.state == "pending"
            and self._unmet.get(node_id, 1) <= 0
            and node_id not in self._preparable_ids
        ):
            self._preparable_ids.add(node_id)
            heapq.heappush(self._preparable, (self._order[node_id], node_id))

    # What the loop asks the index ---------------------------------------

    @property
    def root_resolved(self) -> bool:
        """Whether every node the workflow's result is made of has completed."""
        return not self._root_unmet

    def order(self, node: NodeRun) -> int:
        """Return *node*'s place in registration order, dependencies first."""
        return self._order[node.node_id]

    def pop_preparable(self) -> NodeRun | None:
        """Return the earliest-registered pending node whose dependencies are done.

        Each offer is checked against the dependencies' states; one that does
        not hold is recounted and dropped, to be offered again when it does.
        """
        while self._preparable:
            _, node_id = heapq.heappop(self._preparable)
            self._preparable_ids.discard(node_id)
            node = self._nodes[node_id]
            if node.state != "pending":
                continue
            unmet = sum(
                self._nodes[dep_id].state != "completed" for dep_id in node.node.dependency_ids
            )
            if unmet:
                self._unmet[node_id] = unmet
                continue
            return node
        return None

    def take_finalizable(self) -> list[NodeRun]:
        """Return, in registration order, the nodes whose returned tasks may all be done."""
        taken = sorted(self._finalizable, key=self._order.__getitem__)
        self._finalizable.clear()
        return [self._nodes[node_id] for node_id in taken]

    def pop_possibly_blocked(self) -> NodeRun | None:
        """Return a node that waits on a task that failed or was skipped, if any is queued."""
        if not self._possibly_blocked:
            return None
        return self._nodes[self._possibly_blocked.popleft()]

    def has_possibly_blocked(self) -> bool:
        """Return whether any node is queued to be looked at for a failed dependency."""
        return bool(self._possibly_blocked)

    def has_work(self) -> bool:
        """Return whether another pass of the loop has anything to look at."""
        return bool(self.ready or self.waiting_retry or self._finalizable or self._preparable)

    # Keeping the index honest -------------------------------------------

    def rebuild(self) -> None:
        """Recompute everything from the nodes' states and the graph's edges."""
        self.ready = {i: node for i, node in self._nodes.items() if node.state == "ready"}
        self.waiting_retry = {
            i: node for i, node in self._nodes.items() if node.state == "waiting_retry"
        }
        self._preparable = []
        self._preparable_ids = set()
        self._possibly_blocked = deque()
        self._dynamic_unmet = {}
        self._dynamic_waiters = {}
        self._finalizable = set()
        for node_id, node in self._nodes.items():
            self.rewire(node_id)
            if node.state == "waiting_dynamic":
                self.wait_on_dynamic(node)
        self.set_root(self._root_ids)

    def check(self) -> None:
        """Raise if a full scan finds work the index does not know about.

        Raises
        ------
        AssertionError
            Naming the nodes the index missed.
        """
        scanned = _Scan(nodes=self._nodes)
        problems = {
            "preparable": scanned.preparable - self._preparable_ids,
            "finalizable": scanned.finalizable - self._finalizable,
            "possibly blocked": scanned.blocked - set(self._possibly_blocked),
            "ready": scanned.in_state("ready") ^ set(self.ready),
            "waiting_retry": scanned.in_state("waiting_retry") ^ set(self.waiting_retry),
            "root": {i for i in self._root_ids if self._nodes[i].state != "completed"}
            ^ self._root_unmet,
        }
        missed = {name: sorted(ids) for name, ids in problems.items() if ids}
        if missed:
            raise AssertionError(
                f"The scheduler's wait index disagrees with a full scan: {missed}"
            )


class _Scan:
    """What the loop's work is, found the slow way: by looking at every node."""

    def __init__(self, *, nodes: Mapping[int, NodeRun]) -> None:
        self._nodes = nodes

    def _complete(self, node_ids: Iterable[int]) -> bool:
        return all(self._nodes[node_id].state == "completed" for node_id in node_ids)

    def in_state(self, state: str) -> set[int]:
        return {node_id for node_id, node in self._nodes.items() if node.state == state}

    @property
    def preparable(self) -> set[int]:
        return {
            node_id
            for node_id, node in self._nodes.items()
            if node.state == "pending" and self._complete(node.node.dependency_ids)
        }

    @property
    def finalizable(self) -> set[int]:
        return {
            node_id
            for node_id, node in self._nodes.items()
            if node.state == "waiting_dynamic" and self._complete(node.dynamic_dependency_ids)
        }

    @property
    def blocked(self) -> set[int]:
        return {
            node_id
            for node_id, node in self._nodes.items()
            if node.state not in _TERMINAL_STATES
            and node.state not in _IN_FLIGHT_STATES
            and any(
                self._nodes[dep_id].state in _BLOCKING_STATES
                for dep_id in node.node.dependency_ids | node.dynamic_dependency_ids
            )
        }
