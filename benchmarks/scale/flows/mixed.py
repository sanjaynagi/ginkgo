"""Mixed footprints, a priority and a concurrency cap, so selection is a real choice."""

import os

from ginkgo import file, flow, shell, task

SAMPLES = max(1, (int(os.environ["GINKGO_SCALE_TASKS"]) - 1) // 3)


def _write(name: str, i: int) -> file:
    out = f"results/{name}/{i}.txt"
    return shell(cmd=f"mkdir -p results/{name} && echo {i} > {out}", output=out)


@task(kind="shell")
def light(i: int) -> file:
    return _write("light", i)


@task(kind="shell", threads=2, priority=5)
def medium(i: int) -> file:
    return _write("medium", i)


@task(kind="shell", threads=4)
def heavy(i: int) -> file:
    return _write("heavy", i)


@task(kind="shell")
def gather(light_parts: list[file], medium_parts: list[file], heavy_parts: list[file]) -> file:
    out = "results/final.txt"
    return shell(
        cmd=f"find results -mindepth 2 -name '*.txt' -exec cat {{}} + > {out}", output=out
    )


@flow
def main():
    ids = list(range(SAMPLES))
    return gather(
        light_parts=light().map(i=ids),
        medium_parts=medium().map(i=ids),
        heavy_parts=heavy().map(i=ids, max_concurrent=2),
    )
