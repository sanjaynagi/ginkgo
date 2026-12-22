# Benchmarking

Ginkgo includes a benchmark harness centered on the runnable workflows
under `examples/`.

- The benchmark entry point is `pixi run benchmark`, which runs
  `python -m benchmarks.run`.
- Structured benchmark results are written under `benchmarks/results/`.
- Checked-in slowdown baselines live under `benchmarks/baselines/` as JSON.
- Benchmark runs print a readable terminal summary table in addition to writing
  structured JSON results.
- A dedicated GitHub Actions workflow runs the benchmark lane separately from
  correctness and quality checks.
- The `init` case is the exception to "under `examples/`": it is the `ginkgo
  init` starter project, scaffolded into the benchmark workspace from the
  packaged templates via `write_starter_project`, so the case measures the
  project users are actually given.

## Benchmark Input Provenance

Benchmark-only source manifests live under `benchmarks/sources/`.

- These manifests pin upstream repository, commit SHA, metadata URL, and read
  URL base for generated benchmark datasets.
- The heavier bioinformatics benchmark uses
  [bioinfo_agam.toml](/Users/sanjay.nagi/Software/ginkgo/benchmarks/sources/bioinfo_agam.toml)
  to fetch a pinned metadata table, inject `fastq_1` and `fastq_2`, download
  the selected FASTQs into a benchmark workspace, and point the copied
  `examples/bioinfo` workflow at the generated sample sheet via a config
  overlay.

This keeps the canonical checked-in examples stable for documentation and
correctness tests while still allowing the benchmark lane to exercise a larger
input set.

## Scale Benchmark

`benchmarks/scale/` measures orchestration overhead on large graphs of trivial
tasks, where the example workflows above are too small to show it. The entry
point is `pixi run benchmark-scale`, which runs `python -m benchmarks.scale.run`.

- Each module under `benchmarks/scale/flows/` is one graph shape, sized by the
  `GINKGO_SCALE_TASKS` environment variable:
  - `fanout`: every sample runs two shell steps, then one task gathers them.
    The whole first step is ready at once.
  - `fanout_python`: the same shape with Python tasks passing values.
  - `pipeline`: many samples through a 20-step chain, so the ready set is
    small and the scheduler cycles often.
  - `dynamic`: one task returns the whole fan-out during the run.
  - `mixed`: three footprints, a priority and a concurrency cap, so task
    selection is a real choice.
- Every shape and size gets a fresh workspace. The cold run comes first and
  the cached run reuses its workspace. Each run is its own `ginkgo run`
  process, so wall time includes start-up, as a user would see it.
- A record holds wall time, milliseconds per task, the run's sampled peak RSS,
  and three timing breakdowns read from the ledger: the scheduler loop's
  phases, the run's other timings, and per-task phases summed over all tasks.
- The summary's `marginal ms/task` column is the cost each task added over
  the next size down. Start-up cancels out of it, so a figure that holds
  steady across sizes is linear scaling and one that climbs is overhead
  growing with the graph.
- `--max-growth R` turns the run into a gate. It fails when a task added over
  the next size down cost more than `R` times what a task cost at that
  smaller size, or when any run did not succeed. Both figures come from the
  same machine minutes apart, so the gate holds on a slow or noisy runner
  where a budget in milliseconds would not; the smaller size's figure
  includes start-up, which only loosens it. It catches cost that grows with
  the graph, not a uniform slowdown.
- Results go to `benchmarks/results/scale/`. CI runs `fanout` and `pipeline`
  at 1,000 and 4,000 tasks with `--max-growth 1.5` on every event.
- The runner exits non-zero when any run did not succeed, with or without a
  growth limit: a run that failed measured nothing.

### Scheduler loop timings

`LoopTimings` (`runtime/loop_timings.py`) accumulates the scheduler thread's
time by loop phase, and the evaluator emits one run-level `PhaseTimed` per
phase when the loop ends, so every run's `runs.timings` carries
`scheduler_<phase>_seconds`:

| Phase | What it covers |
|-------|----------------|
| `retry` | promoting due retries and finding the next retry deadline |
| `skip` | marking tasks blocked by an ignored failure |
| `prepare` | resolving inputs and cache lookups for tasks whose dependencies finished, including completing cache hits |
| `finalize` | completing tasks that were waiting on their dynamic children |
| `select` | choosing which ready tasks to dispatch |
| `dispatch` | starting the selected tasks |
| `wait` | idle, waiting for work in flight |
| `complete` | handling finished work: results, outputs, cache entries |

Phases are exclusive. A phase entered inside another pauses the outer one, so
the totals add up to the time the loop ran. When `wait` is near zero the
scheduler thread is the bottleneck: tasks finish faster than it can handle
them.

For a breakdown inside a phase, sample the scheduler thread with py-spy and
keep only `MainThread` stacks:

```bash
py-spy record -r 250 --threads --format raw -o run.raw -- \
  python -m ginkgo.cli run flow.py --jobs 32
```

Sampling slows the run several-fold, so read the profile for proportions and
the loop timings of an unprofiled run for absolute cost.
