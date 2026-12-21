"""Where the scheduler loop's own time goes."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
import time


class LoopTimings:
    """Seconds the scheduler thread spent in each named part of its loop.

    Phases are exclusive: entering one pauses the phase around it, so a phase
    nested in another is not counted twice and the totals add up to the time
    the loop was measured for.
    """

    def __init__(self) -> None:
        self._seconds: defaultdict[str, float] = defaultdict(float)
        self._stack: list[str] = []
        self._mark = 0.0

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Attribute the time spent inside the block to *name*."""
        now = time.perf_counter()
        if self._stack:
            self._seconds[self._stack[-1]] += now - self._mark
        self._stack.append(name)
        self._mark = now
        try:
            yield
        finally:
            now = time.perf_counter()
            self._seconds[name] += now - self._mark
            self._stack.pop()
            self._mark = now

    def totals(self) -> dict[str, float]:
        """Return the seconds recorded so far, by phase."""
        return dict(self._seconds)
