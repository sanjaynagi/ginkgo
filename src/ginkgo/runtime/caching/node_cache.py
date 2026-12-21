"""The cache as the evaluator sees it: asked about one node at a time.

Three objects share the word *cache*, and each owns a different thing:

``CacheIndex`` (``index.py``)
    The rows. Every fact about an entry that lives in the database.
``CacheStore`` (``cache.py``)
    The bytes and the keys. Builds a cache key from a task and its arguments,
    writes and reads ``cache/<key>/output.json``, and owns the artifacts an
    entry names.
``NodeCache`` (here)
    The question the evaluator actually asks: *is there a result for this
    node?* It carries the two lookup paths — the content-addressed key and the
    stat-index fast path for ``--trust-mtimes`` runs — and the bookkeeping both
    share with task completion. Every method takes a node.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ginkgo.core.task import TaskDef
from ginkgo.runtime.caching.cache import MISSING, CacheStore, DynamicTemplate
from ginkgo.runtime.caching.digest_registry import DigestRegistry
from ginkgo.runtime.caching.index import CacheIndex
from ginkgo.runtime.task_validation import (
    TaskValidator,
    declared_output_paths,
    output_path_matches_kind,
)

if TYPE_CHECKING:
    from ginkgo.runtime.evaluator import NodeRun


@dataclass(frozen=True, kw_only=True)
class CacheHit:
    """A validated cached result for one node.

    ``value`` is the stored result, or the :class:`DynamicTemplate` of a task
    that returned task expressions. ``artifact_ids`` maps the entry's output
    paths to the artifacts that hold them, and ``extra`` is what the task's
    runner stored with the entry.
    """

    value: Any
    cache_key: str
    artifact_ids: dict[str, str]
    extra: dict[str, Any] | None = None


@dataclass(kw_only=True)
class NodeCache:
    """Whether one node has a cached result, and what follows from the answer.

    Owns the two lookup paths — content-addressed keys and the stat-index
    fast path for ``--trust-mtimes`` runs — plus the bookkeeping both
    share with task completion: recording stat-index entries and
    propagating output digests. Lookups return a :class:`CacheHit` or
    ``None``; marking the node complete (events, provenance, notebook
    replay) stays with the evaluator.
    """

    cache_store: CacheStore
    validator: TaskValidator
    digests: DigestRegistry
    index: CacheIndex

    def content_lookup(self, *, node: NodeRun) -> CacheHit | None:
        """Return a valid content-addressed cached result for a prepared node.

        The cache key is computed first, as :meth:`ensure_cache_key` does. A
        dynamic task's entry holds a :class:`DynamicTemplate`: only its
        declared ``Out[...]`` paths are restored, since the children it
        replays validate and restore their own outputs.
        """
        self.ensure_cache_key(node=node)
        assert node.cache_key is not None
        assert node.resolved_args is not None
        # One read of the index row serves the presence check, the
        # environment check, output validation and the hit that is returned.
        entry = self.index.entry(node.cache_key)
        if entry is None:
            return None
        cached_result = self.cache_store.load(
            cache_key=node.cache_key, task_def=node.task_def, entry=entry
        )
        if cached_result is MISSING:
            return None
        artifact_ids = entry.artifact_ids
        valid = self._is_valid_cached_result(
            cache_key=node.cache_key,
            task_def=node.task_def,
            value=cached_result,
            resolved_args=node.resolved_args,
            artifact_ids=artifact_ids,
        )
        if not valid:
            return None
        return CacheHit(
            value=cached_result,
            cache_key=node.cache_key,
            artifact_ids=artifact_ids,
            extra=entry.extra,
        )

    def ensure_cache_key(self, *, node: NodeRun) -> None:
        """Compute and store a prepared node's cache key and input hashes, once.

        Digests already known for upstream outputs are folded in rather than
        re-hashed.
        """
        assert node.resolved_args is not None
        if node.cache_key is None or node.input_hashes is None:
            cache_key, input_hashes = self.cache_store.build_cache_key(
                task_def=node.task_def,
                resolved_args=node.resolved_args,
                extra_source_hash=node.extra_source_hash,
                known_digests=self.digests.known,
            )
            node.cache_key = cache_key
            node.input_hashes = input_hashes
            node.input_labels = self.cache_store.label_inputs(
                task_def=node.task_def,
                resolved_args=node.resolved_args,
            )
            node.content_input_digests = self.cache_store.content_tracked_input_digests(
                task_def=node.task_def,
                resolved_args=node.resolved_args,
            )

    def written_str_inputs(self, *, node: NodeRun) -> list[tuple[str, str]]:
        """Return ``(parameter, path)`` for plain-``str`` inputs the just-run task wrote.

        Such a path is content-hashed as an input, so a task that writes it
        (a log it appends to, a legacy ``output_path: str``) changes its own
        key and re-runs every time. The caller warns; the fix is to annotate
        the parameter ``Out[file]`` or ``untracked``.
        """
        before = node.content_input_digests
        if not before:
            return []
        return sorted(self.cache_store.written_inputs(before=before))

    def lookup_by_stat(self, *, node: NodeRun) -> CacheHit | None:
        """Return a stat-index cached result for ``--trust-mtimes`` mode.

        On a hit the node's cache key is set to the indexed content key and
        its input hashes are cleared: trust-mtimes mode only checks that
        output files exist, not that their content matches the artifact
        store.
        """
        if node.resolved_args is None:
            # Nothing has been resolved yet, so there is no fingerprint to
            # take — the same guard the recording side has always had.
            return None
        stat_key = self.cache_store.stat_fingerprint(
            task_def=node.task_def,
            resolved_args=node.resolved_args,
            extra_source_hash=node.extra_source_hash,
        )
        content_key = self.index.stat_index_lookup(stat_key)
        if content_key is None:
            return None

        entry = self.index.entry(content_key)
        if entry is None:
            return None
        cached_result = self.cache_store.load(
            cache_key=content_key, task_def=node.task_def, entry=entry
        )
        if cached_result is MISSING or not self._declared_outputs_present(
            task_def=node.task_def,
            resolved_args=node.resolved_args,
        ):
            return None

        node.cache_key = content_key
        node.input_hashes = {}
        node.input_labels = self.cache_store.label_inputs(
            task_def=node.task_def,
            resolved_args=node.resolved_args,
        )
        return CacheHit(
            value=cached_result,
            cache_key=content_key,
            artifact_ids=entry.artifact_ids,
            extra=entry.extra,
        )

    def record_stat_index_entry(self, *, node: NodeRun, cache_key: str) -> None:
        """Record a stat-index entry for a completed task."""
        if node.resolved_args is None:
            return
        stat_key = self.cache_store.stat_fingerprint(
            task_def=node.task_def,
            resolved_args=node.resolved_args,
            extra_source_hash=node.extra_source_hash,
            input_hashes=node.input_hashes,
        )
        self.index.record_stat_index(stat_key=stat_key, cache_key=cache_key)

    def propagate_known_digests(self, *, artifact_ids: dict[str, str]) -> None:
        """Populate the digest registry from a cache entry's artifact IDs.

        Called on cache hits so that downstream tasks can skip re-hashing
        file outputs that this task produced.
        """
        self.digests.record_artifacts(artifact_ids)

    def _is_valid_cached_result(
        self,
        *,
        cache_key: str,
        task_def: TaskDef,
        value: Any,
        resolved_args: dict[str, Any],
        artifact_ids: dict[str, str],
    ) -> bool:
        """Return whether a cached value still satisfies return validation.

        For file/folder outputs, returned or declared ``Out[...]``, the cache
        store ensures the working tree has a matching writable
        materialization before standard return validation checks run.
        """
        if not self.cache_store.validate_cached_outputs(
            cache_key=cache_key,
            task_def=task_def,
            value=value,
            resolved_args=resolved_args,
            artifact_ids=artifact_ids,
        ):
            return False
        if isinstance(value, DynamicTemplate):
            return True
        try:
            self.validator.validate_return_value(task_def=task_def, value=value)
        except (FileNotFoundError, TypeError, ValueError):
            return False
        return True

    def _declared_outputs_present(
        self,
        *,
        task_def: TaskDef,
        resolved_args: dict[str, Any] | None,
    ) -> bool:
        """Return whether every ``Out[...]`` parameter's path still exists.

        A hit whose declared outputs are missing on disk (or the wrong kind)
        is treated as a miss, so the task re-runs and writes them again.
        """
        if resolved_args is None or not task_def.output_params:
            return True
        return all(
            output_path_matches_kind(path=path, kind=kind)
            for _, path, kind in declared_output_paths(
                task_def=task_def, resolved_args=resolved_args
            )
        )
