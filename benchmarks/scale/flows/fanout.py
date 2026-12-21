"""Wide fan-out: every sample runs two shell steps, then one task gathers them all."""

import os

from ginkgo import file, flow, shell, task

SAMPLES = max(1, (int(os.environ["GINKGO_SCALE_TASKS"]) - 1) // 2)


@task(kind="shell")
def first(i: int) -> file:
    out = f"results/a/{i}.txt"
    return shell(cmd=f"mkdir -p results/a && echo {i} > {out}", output=out)


@task(kind="shell")
def second(i: int, a: file) -> file:
    out = f"results/b/{i}.txt"
    return shell(cmd=f"mkdir -p results/b && cat {a} > {out}", output=out)


@task(kind="shell")
def gather(parts: list[file]) -> file:
    out = "results/final.txt"
    return shell(cmd=f"find results/b -name '*.txt' -exec cat {{}} + > {out}", output=out)


@flow
def main():
    ids = list(range(SAMPLES))
    a = first().map(i=ids)
    return gather(parts=second().map(i=ids, a=a))
