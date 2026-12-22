"""Many samples through a deep pipeline: a small ready set, and many scheduler cycles."""

import os

from ginkgo import file, flow, shell, task

DEPTH = 20
SAMPLES = max(1, (int(os.environ["GINKGO_SCALE_TASKS"]) - 1) // DEPTH)


@task(kind="shell")
def step(sample: int, depth: int, previous: file | None = None) -> file:
    out = f"results/{depth}/{sample}.txt"
    source = f"cat {previous}" if previous is not None else f"echo {sample}"
    return shell(cmd=f"mkdir -p results/{depth} && {source} > {out}", output=out)


@task(kind="shell")
def gather(parts: list[file]) -> file:
    out = "results/final.txt"
    return shell(
        cmd=f"find results/{DEPTH - 1} -name '*.txt' -exec cat {{}} + > {out}", output=out
    )


@flow
def main():
    ends = []
    for sample in range(SAMPLES):
        previous = None
        for depth in range(DEPTH):
            previous = step(sample=sample, depth=depth, previous=previous)
        ends.append(previous)
    return gather(parts=ends)
