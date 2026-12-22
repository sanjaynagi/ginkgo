"""Dynamic expansion: one task returns the whole fan-out while the run is under way."""

import os

from ginkgo import flow, task

BRANCHES = max(1, int(os.environ["GINKGO_SCALE_TASKS"]) - 2)


@task()
def work(i: int) -> int:
    return i + 1


@task()
def plan(branches: int):
    return work().map(i=list(range(branches)))


@task()
def gather(parts: list[int]) -> int:
    return sum(parts)


@flow
def main():
    return gather(parts=plan(branches=BRANCHES))
