"""The fan-out shape with Python tasks passing values, so no files are involved."""

import os

from ginkgo import flow, task

SAMPLES = max(1, (int(os.environ["GINKGO_SCALE_TASKS"]) - 1) // 2)


@task()
def first(i: int) -> int:
    return i + 1


@task()
def second(value: int) -> int:
    return value * 2


@task()
def gather(parts: list[int]) -> int:
    return sum(parts)


@flow
def main():
    a = first().map(i=list(range(SAMPLES)))
    return gather(parts=second().map(value=a))
