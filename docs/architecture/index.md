# Ginkgo Architecture

Ginkgo is a Python-based workflow orchestrator for scientific and data workflows. The current implementation is local-first and centered on a lazy expression-tree DSL, content-addressed caching, reproducible task environments via Pixi, and run provenance that is inspectable from the CLI.

This directory is the internal architecture reference. It is split into topic files so agents and humans can read only the sections relevant to a given task rather than the full document. For end-user-facing documentation see `docs/site/`.

## Current Status

The repository currently implements:

- A lazy DSL built around `@flow`, `@task`, `Expr`, and `ExprList` for
  declarative workflow construction
- Concurrent local execution with dynamic DAG expansion, resource-aware
  scheduling, and explicit task kinds for Python, shell, notebook, and script
  work
- Content-addressed caching, artifact storage, and value transport for common
  Python values and path-based outputs
- Early cache completion for warm runs, including prepare-phase cache hits that
  avoid environment preparation for cached tasks and allow version-pinned
  remote inputs to skip staging on warm reruns
- Reproducible environment dispatch through Pixi for local shell execution and
  container-backed execution for shell tasks
- Provenance capture, logs, machine-readable runtime events, and structured
  inspection and diagnostics through the CLI, all reading one event-sourced
  SQLite ledger at `.ginkgo/ginkgo.db`; each run directory keeps a
  `manifest.yaml` export of what that run did, for a person to read. The cache
  index, the artifact records and the remote-input staging cache are tables in the same database — no file index survives — and
  `ginkgo db check | prune | vacuum` maintain it
- A read surface over that ledger — `ginkgo.query` in Python, and `runs`,
  `history`, `why`, `export` and read-only `query` SQL from the CLI
- Remote task execution via Kubernetes (GKE, EKS, OKE) and GCP Batch, through
  the first-party ginkgo-k8s and ginkgo-gcp plugins, with
  per-task GPU/memory/CPU resource declarations, code-sync packaging, and
  full provenance integration
- Remote-input access policy with staged download or FUSE streaming
  (gcsfuse / mountpoint-s3 / rclone), per-ref / per-task / pattern / config
  resolution, cache-stable mode switching, and graceful fallback
- A canonical project layout built on a fixed `workflow/` package, with workflow
  autodiscovery, scaffolded project initialization, and a structure-agnostic
  module loader for non-canonical layouts
- An example-driven benchmark harness with generated benchmark inputs, checked-
  in baselines, and a separate CI lane for slowdown detection
- Non-fatal task failures: `@task(on_failure="ignore")` and
  `ginkgo run --keep-going` keep dispatching after a failure, skipping only
  what depended on it and exiting 3 rather than 1
- Selective retry policies with exponential backoff, size- and count-based
  cache eviction, task-level scheduling priority as a strict tiebreaker, and
  end-of-run failure classification that groups diagnostics by category
- Declared workflow parameters via `ginkgo.param(...)`, resolved from the CLI,
  the config `[params]` table, or a declared default, with generated
  `ginkgo run <workflow> --help`, structured enumeration through
  `ginkgo inspect workflow`, and per-parameter source recorded in provenance
- Sub-workflow composition via `@task(kind="subworkflow")` returning a
  `subworkflow(path, params=..., config=...)` descriptor, running the
  child workflow as an opaque `ginkgo run` subprocess, with the child
  recording its parent in the ledger so the parent can find it

## Topic Map

Each topic file below is self-contained. Load only the pages relevant to your task.

- [Canonical Workflow Project Layout](project-layout.md) — expected structure of a user-authored workflow repository.
- [Package Layout](package-layout.md) — the `ginkgo/` source tree.
- [Execution Model](execution-model.md) — flow construction, dynamic DAG expansion, scheduling, remote references, worker-affine staging, execution backends.
- [Task Model](task-model.md) — Python, shell, notebook, and script task kinds; path-oriented special types.
- [Caching](caching.md) — cache keying, hashing, artifact store, and cache maintenance.
- [Reporting](reporting.md) — static HTML report export, typed report data, and bundle layout.
- [Value Transport](value-transport.md) — codec layer for cross-process task inputs/outputs.
- [Configuration, Parameters, and Secrets](config-secrets.md) — config layering, `ginkgo.param` declarations and resolution, secret references, resolvers, and redaction.
- [Provenance and Run State](provenance.md) — how a run is recorded, the read model, and the on-disk run layout.
- [Provenance Store](store.md) — the SQLite ledger and its projections: schema, pragmas, versioning, `ginkgo db`.
- [CLI](cli.md) — available commands and capabilities.
- [Plugins](plugins.md) — the plugin registry, its extension points, discovery, the dispatch sites that use it, and the first-party plugin distributions.
- [Remote Execution](remote-execution.md) — `RemoteExecutor` protocol, Kubernetes and GCP Batch executors, remote worker, code sync, GCS backend, infrastructure scripts.
- [Remote Input Access](remote-input-access.md) — staged vs FUSE-mounted access strategies, per-input policy resolution, mount lifecycle, pod security, fallback semantics.
- [Agent Operability](agent-operability.md) — runtime event protocol, agent-mode output, structured inspection/diagnostics, Slack notifications.
- [Documentation Stack](documentation-stack.md) — Sphinx + MyST site under `docs/site/`.
- [Benchmarking](benchmarking.md) — benchmark harness, input provenance, the scale benchmark and scheduler loop timings.
- [Validation Workflows](validation.md) — canonical workflow families and example corpus.
- [Current Constraints](constraints.md) — active runtime boundaries and tradeoffs.
