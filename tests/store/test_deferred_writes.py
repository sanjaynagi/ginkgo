"""Held index writes, writers taking turns, and what they leave a reader."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

from ginkgo import file, task
from ginkgo.runtime import rundir
from ginkgo.runtime.artifacts.artifact_model import ArtifactRecord
from ginkgo.runtime.caching.cache import CacheStore
from ginkgo.runtime.caching.hash_memo import HashMemo
from ginkgo.runtime.caching.index import CacheIndex
from ginkgo.runtime.events import GraphNodeRegistered, RunStarted, TaskCompleted
from ginkgo.runtime.store_recorder import stored_event
from ginkgo.store import direct_index
from ginkgo.store import sqlite as sqlite_module
from ginkgo.store.errors import StoreLockedError
from ginkgo.store.protocol import ProjectionOp
from ginkgo.store.sqlite import open_store
from ginkgo.store.writer import StoreWriter


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "ginkgo.db"


@pytest.fixture
def index(db_path: Path):
    with CacheIndex.open(path=db_path) as opened:
        yield opened


def _rows(db_path: Path, table: str) -> int:
    """Count a table's rows as another connection sees them."""
    with open_store(db_path, readonly=True) as store:
        return store.query(f"SELECT count(*) AS n FROM {table}")[0]["n"]  # noqa: S608


def _artifact(artifact_id: str, **overrides) -> ArtifactRecord:
    fields: dict[str, Any] = {
        "artifact_id": artifact_id,
        "kind": "blob",
        "digest_algorithm": "blake3",
        "digest_hex": artifact_id,
        "extension": ".txt",
        "size": 3,
        "created_at": "2026-01-01T00:00:00+00:00",
        "storage_backend": "local",
    }
    return ArtifactRecord(**{**fields, **overrides})


class TestDeferredWrites:
    def test_writes_are_committed_together_when_the_block_ends(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            index.record_stat_index(stat_key="s1", cache_key="k1")
            index.record_stat_index(stat_key="s2", cache_key="k2")
            assert _rows(db_path, "stat_index") == 0

        assert _rows(db_path, "stat_index") == 2

    def test_a_read_sees_what_was_written_before_it(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            index.record_stat_index(stat_key="s1", cache_key="k1")

            assert index.stat_index_lookup("s1") == "k1"
            # Answering meant committing.
            assert _rows(db_path, "stat_index") == 1

    def test_outside_a_block_every_write_is_committed_at_once(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        index.record_stat_index(stat_key="s1", cache_key="k1")

        assert _rows(db_path, "stat_index") == 1

    def test_nested_blocks_commit_when_the_outermost_ends(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            with index.deferring_writes():
                index.record_stat_index(stat_key="s1", cache_key="k1")
            assert _rows(db_path, "stat_index") == 0

        assert _rows(db_path, "stat_index") == 1

    def test_a_block_that_raises_still_commits_what_was_written(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with pytest.raises(RuntimeError, match="boom"), index.deferring_writes():
            index.record_stat_index(stat_key="s1", cache_key="k1")
            raise RuntimeError("boom")

        assert _rows(db_path, "stat_index") == 1

    def test_held_writes_are_committed_once_there_are_many(
        self, index: CacheIndex, db_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(direct_index, "_MAX_HELD_OPS", 3)

        with index.deferring_writes():
            for n in range(4):
                index.record_stat_index(stat_key=f"s{n}", cache_key="k")
            assert _rows(db_path, "stat_index") == 3

    def test_closing_commits_what_is_held(self, db_path: Path) -> None:
        index = CacheIndex.open(path=db_path)
        held = index.deferring_writes()
        held.__enter__()
        index.record_stat_index(stat_key="s1", cache_key="k1")

        index.close()

        assert _rows(db_path, "stat_index") == 1

    def test_a_hit_count_waits_for_the_block_whatever_is_read(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        index.record_entry(
            cache_key="k1",
            meta={"function": "pkg.produce", "version": 1, "source_hash": "src-1"},
            artifact_ids={},
            size_bytes=0,
            run_id=None,
        )

        def hits() -> int:
            with open_store(db_path, readonly=True) as store:
                return store.query("SELECT hit_count FROM cache_entries")[0]["hit_count"]

        with index.deferring_writes():
            index.record_hit("k1")
            index.record_hit("k1")
            assert index.entry("k1") is not None
            assert hits() == 0

        assert hits() == 2

    def test_a_read_only_index_refuses_a_write_inside_a_block(self, db_path: Path) -> None:
        CacheIndex.open(path=db_path).close()

        with CacheIndex.open(path=db_path, readonly=True) as reader, reader.deferring_writes():
            with pytest.raises(Exception, match="read-only"):
                reader.record_stat_index(stat_key="s1", cache_key="k1")


class TestHeldDigestsAndArtifacts:
    def test_a_held_digest_is_answered_without_committing(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            index.record_digest(kind="file", fingerprint="f1", digest="d1")

            assert index.digest(kind="file", fingerprint="f1") == "d1"
            assert index.digest(kind="file", fingerprint="other") is None
            assert _rows(db_path, "digest_memo") == 0

        assert index.digest(kind="file", fingerprint="f1") == "d1"

    def test_a_held_artifact_reads_as_its_row_will(self, index: CacheIndex, db_path: Path) -> None:
        index.record_artifact(_artifact("a1", remote_uri="s3://bucket/a1"))

        with index.deferring_writes():
            # The upsert keeps the first created_at and a known remote_uri.
            index.record_artifact(_artifact("a1", created_at="2027-01-01T00:00:00+00:00"))
            index.record_artifact(_artifact("a2"))
            held = (index.artifact("a1"), index.artifact("a2"))
            assert _rows(db_path, "artifacts") == 1

        assert (index.artifact("a1"), index.artifact("a2")) == held
        assert held[0] is not None and held[0].remote_uri == "s3://bucket/a1"
        assert held[0].created_at == "2026-01-01T00:00:00+00:00"

    def test_a_forgotten_artifact_is_not_answered_from_what_was_held(
        self, index: CacheIndex
    ) -> None:
        with index.deferring_writes():
            index.record_artifact(_artifact("a1"))
            index.forget_artifact("a1")

            assert index.artifact("a1") is None
            assert index.artifact_ids() == []


class TestWritersTakeTurns:
    def test_a_second_connection_waits_for_the_first_to_commit(self, db_path: Path) -> None:
        first = open_store(db_path, readonly=False, thread_shared=True)
        second = open_store(db_path, readonly=False, thread_shared=True)
        inside = threading.Event()
        order: list[str] = []

        def hold() -> None:
            with first.transaction():
                inside.set()
                time.sleep(0.2)
                order.append("first")

        holder = threading.Thread(target=hold)
        holder.start()
        inside.wait()
        with second.transaction():
            order.append("second")
        holder.join()
        first.close()
        second.close()

        assert order == ["first", "second"]

    def test_a_writer_that_never_gets_its_turn_reports_the_lock(
        self, db_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(sqlite_module, "BUSY_TIMEOUT_MS", 50)
        first = open_store(db_path, readonly=False, thread_shared=True)
        second = open_store(db_path, readonly=False, thread_shared=True)

        with first.transaction():
            with pytest.raises(StoreLockedError):
                with second.transaction():
                    pass

        # The turn is given back: both can write again.
        with second.transaction():
            second.apply([ProjectionOp(sql="DELETE FROM stat_index", params=())])
        first.close()
        second.close()


def test_task_ends_already_queued_are_committed_together(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    commits: list[int] = []
    commit = StoreWriter._commit

    def counting(self, store, batch) -> None:
        commits.append(len(batch))
        commit(self, store, batch)

    monkeypatch.setattr(StoreWriter, "_commit", counting)
    writer = StoreWriter(path=tmp_path / "ginkgo.db", run_id="run-1")
    # Queued before the writer starts, so all of it is waiting when it looks.
    writer.put(stored_event(RunStarted(run_id="run-1", workflow="flow.py")))
    for n in range(20):
        task_id = f"task_{n:04d}"
        writer.put(
            stored_event(
                GraphNodeRegistered(run_id="run-1", task_id=task_id, node_id=n, task_name="demo")
            )
        )
        writer.put(
            stored_event(
                TaskCompleted(run_id="run-1", task_id=task_id, task_name="demo", attempt=1)
            )
        )
    writer.start()
    writer.close()

    assert sum(commits) == 41
    assert len(commits) == 1


class TestWarmOutputHashes:
    def test_saving_after_warming_reads_no_output_again(self, tmp_path: Path) -> None:
        @task()
        def produce() -> file:
            return file("out.txt")

        out = tmp_path / "out.txt"
        out.write_text("abc")
        with CacheIndex.in_memory() as index:
            memo = HashMemo(index=index)
            store = CacheStore(index=index, root=tmp_path / "cache", hash_memo=memo)

            store.warm_output_hashes(result=file(str(out)), task_def=produce, resolved_args={})
            assert memo.reads == 1
            store.save(
                cache_key="k1",
                result=file(str(out)),
                task_def=produce,
                resolved_args={},
                input_hashes={},
            )

            assert memo.reads == 1

    def test_an_output_that_is_missing_is_left_for_save_to_report(self, tmp_path: Path) -> None:
        @task()
        def produce() -> file:
            return file("out.txt")

        with CacheIndex.in_memory() as index:
            memo = HashMemo(index=index)
            store = CacheStore(index=index, root=tmp_path / "cache", hash_memo=memo)

            store.warm_output_hashes(
                result=file(str(tmp_path / "absent.txt")), task_def=produce, resolved_args={}
            )

            assert memo.reads == 0

    def test_a_locked_database_does_not_fail_the_task_that_wrote_the_output(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        @task()
        def produce() -> file:
            return file("out.txt")

        out = tmp_path / "out.txt"
        out.write_text("abc")

        def locked(self: CacheIndex, **_: Any) -> None:
            raise StoreLockedError(path=tmp_path / "ginkgo.db", timeout_ms=1)

        monkeypatch.setattr(CacheIndex, "record_digest", locked)
        with CacheIndex.in_memory() as index:
            store = CacheStore(
                index=index, root=tmp_path / "cache", hash_memo=HashMemo(index=index)
            )

            store.warm_output_hashes(result=file(str(out)), task_def=produce, resolved_args={})


def test_the_manifest_is_the_same_document_whichever_dumper_writes_it() -> None:
    manifest = {
        "run_id": "20260101_000000_000000_abcdef12",
        "status": "succeeded",
        "params": {"threshold": 0.5, "names": ["a", "b"], "note": None, "flag": True},
        "tasks": {
            f"task_{n:04d}": {
                "name": "pkg.step",
                "label": f"step[{n}] — ünïcode: 'quoted' \"double\"",
                "inputs": {
                    "i": n,
                    "path": "results/a/" + "x" * 120,
                    "multi": "line one\nline two",
                },
                "timings": {"prepare_seconds": 0.001234, "empty": ""},
                "dependency_ids": [f"task_{m:04d}" for m in range(n)],
            }
            for n in range(5)
        },
    }

    text = rundir.manifest_text(manifest)

    assert text == yaml.safe_dump(manifest, sort_keys=False, default_flow_style=False)
    assert yaml.safe_load(text) == manifest


class TestAbsentArtifactsAreRemembered:
    """A missing artifact row is looked up once per block, not once per ask."""

    def test_a_miss_is_not_queried_again_inside_the_block(
        self, index: CacheIndex, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        queries: list[str] = []
        original = index._store.query

        def counting(sql: str, params: Any = ()) -> Any:
            queries.append(sql)
            return original(sql, params)

        monkeypatch.setattr(index._store, "query", counting)
        with index.deferring_writes():
            assert index.artifact("a" * 64) is None
            assert index.artifact("a" * 64) is None
        assert len(queries) == 1

    def test_a_recorded_artifact_is_no_longer_absent(self, index: CacheIndex) -> None:
        with index.deferring_writes():
            assert index.artifact("a" * 64) is None
            index.record_artifact(_artifact("a" * 64))
            assert index.artifact("a" * 64) is not None
        assert index.artifact("a" * 64) is not None

    def test_a_miss_is_forgotten_when_the_block_ends(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            assert index.artifact("a" * 64) is None
        with CacheIndex.open(path=db_path) as other:
            other.record_artifact(_artifact("a" * 64))
        with index.deferring_writes():
            assert index.artifact("a" * 64) is not None


def test_a_stat_in_hand_gives_the_same_digest(index: CacheIndex, tmp_path: Path) -> None:
    path = tmp_path / "out.txt"
    path.write_text("payload")
    resolved = path.resolve()
    memo = HashMemo(index=index)
    assert memo.hash_stated_file(resolved, resolved.stat()) == HashMemo(index=index).hash_file(
        path
    )


class TestReadsCommitOnlyTheirOwnTables:
    """A read leaves held writes to tables it does not draw on."""

    def test_a_read_of_another_table_commits_nothing(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            index.record_stat_index(stat_key="s1", cache_key="k1")

            assert index.entry("k1") is None
            assert not index.has_entry("k1")
            assert _rows(db_path, "stat_index") == 0
        assert _rows(db_path, "stat_index") == 1

    def test_a_read_that_names_no_table_commits_everything(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        with index.deferring_writes():
            index.record_stat_index(stat_key="s1", cache_key="k1")

            assert index.cache_keys() == []
            assert _rows(db_path, "stat_index") == 1

    def test_a_write_that_names_no_table_is_committed_by_any_read(
        self, index: CacheIndex, db_path: Path
    ) -> None:
        index.record_stat_index(stat_key="s1", cache_key="k1")
        with index.deferring_writes():
            index._write(ProjectionOp(sql="DELETE FROM stat_index", params=()))

            assert index.entry("k1") is None
            assert _rows(db_path, "stat_index") == 0

    def test_a_held_entry_is_read_back(self, index: CacheIndex) -> None:
        with index.deferring_writes():
            index.record_entry(
                cache_key="k1",
                meta={"function": "pkg.produce", "version": 1, "source_hash": "src-1"},
                artifact_ids={"out.txt": "a1"},
                size_bytes=0,
                run_id=None,
            )

            entry = index.entry("k1")
            assert entry is not None
            assert entry.artifact_ids == {"out.txt": "a1"}


def test_cached_task_ends_wait_for_the_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    commits: list[int] = []
    commit = StoreWriter._commit

    def counting(self, store, batch) -> None:
        commits.append(len(batch))
        commit(self, store, batch)

    monkeypatch.setattr(StoreWriter, "_commit", counting)
    writer = StoreWriter(path=tmp_path / "ginkgo.db", run_id="run-1")
    writer.start()
    writer.put(stored_event(RunStarted(run_id="run-1", workflow="flow.py")))
    writer.flush()
    commits.clear()

    # Put one at a time with the writer idle: each would be committed alone
    # if a cached completion were treated as the end of running work.
    for n in range(20):
        task_id = f"task_{n:04d}"
        writer.put(
            stored_event(
                GraphNodeRegistered(run_id="run-1", task_id=task_id, node_id=n, task_name="demo")
            )
        )
        writer.put(
            stored_event(
                TaskCompleted(
                    run_id="run-1", task_id=task_id, task_name="demo", attempt=1, status="cached"
                )
            )
        )
        time.sleep(0.001)
    writer.close()

    assert sum(commits) == 40
    assert len(commits) < 10


def test_a_stored_event_is_what_its_payload_would_have_made() -> None:
    event = TaskCompleted(
        run_id="run-1",
        task_id="task_0001",
        task_name="demo",
        attempt=2,
        cache_key="k1",
        status="cached",
        outputs=[{"path": "out.txt", "nested": {"a": [1, 2]}}],
    )
    payload = event.to_payload()

    assert stored_event(event).fields() == payload
