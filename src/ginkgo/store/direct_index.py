"""The base of every index that writes its own rows.

Most tables in the database are projections: the recorder's writer thread
replays the event ledger into them and nothing else touches them. The cache's
rows and the remote-input staging rows are not. They are written *directly*, by
the code that owns the fact, at the moment it becomes true — because a cache
save has to be visible to the ``load`` that may follow it microseconds later.

A direct index is therefore a small thing: an open store, a lock so the
evaluator's threads can share one connection, and a transaction helper.

Every write is its own transaction unless the caller is inside
:meth:`DirectIndex.deferring_writes`. There, writes are held in memory and
committed together when the block ends, and a read commits them first, so
the index never answers without what it was told. A scheduler handling many
finished tasks in one pass then takes the database's write lock once, not
several times per task. Opening
one is a decision — to write (:meth:`open`), to read (:meth:`for_reading`), or
to keep the rows to this process (:meth:`in_memory`) — because the first of
those creates a database and its schema. Constructing one never does.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self, Sequence

from ginkgo.store.protocol import ProjectionOp, ProvenanceStore
from ginkgo.store.sqlite import MEMORY, open_store

__all__ = ["DirectIndex"]

_MAX_HELD_OPS = 4096
"""Held writes are committed once there are this many, however long the block."""


class DirectIndex:
    """A store connection, a lock, and the transaction the two make possible.

    Parameters
    ----------
    store : ProvenanceStore
        An open store. The index owns it and closes it with :meth:`close`.
    """

    def __init__(self, *, store: ProvenanceStore) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._deferring = 0
        self._held: list[ProjectionOp] = []
        # Whether a held write changes what some read would return.
        # The tables the held writes change that a read could return; ``*``
        # stands for a write that did not say.
        self._held_tables: set[str] = set()

    @classmethod
    def open(cls, *, path: Path, readonly: bool = False) -> Self:
        """Open the index for writing, creating the database if it is missing.

        Parameters
        ----------
        path : Path
            The database file, normally ``WorkspaceLayout.db``.
        readonly : bool, optional
            Open a reader instead: it never creates the file or its
            schema, and fails if there is nothing there to read.

        Returns
        -------
        Self
        """
        return cls(store=open_store(Path(path), readonly=readonly, thread_shared=True))

    @classmethod
    def in_memory(cls) -> Self:
        """Return an index over a private database that touches no filesystem.

        What a remote worker gets: it has the artifacts it staged but not the
        workspace that indexes them, and creating a database in a pod's scratch
        directory would record rows nothing will ever read.
        """
        return cls(store=open_store(MEMORY, thread_shared=True))

    @classmethod
    def for_reading(cls, path: Path) -> Self:
        """Return a read-only index over *path*, or an empty one if it is absent.

        A workspace nobody has run anything in has no database and nothing to
        report, which is an answer rather than an error — and a read path must
        never be the thing that creates one.
        """
        if not Path(path).is_file():
            return cls.in_memory()
        return cls.open(path=path, readonly=True)

    @property
    def store(self) -> ProvenanceStore:
        """The store this index reads and writes."""
        return self._store

    def close(self) -> None:
        """Commit any held writes and release the connection.

        Safe to call more than once.
        """
        with self._lock:
            self.flush()
            self._store.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    @contextmanager
    def deferring_writes(self) -> Iterator[None]:
        """Hold the writes made inside the block and commit them together.

        Nothing is lost to a reader of this index: a read commits what is
        held before it runs. Another connection sees the writes when the
        block ends. A process that dies inside the block loses the writes
        still held, exactly as it would lose one it had not reached yet.

        Blocks nest; the writes are committed when the outermost ends,
        whether or not it raised. Writes from every thread sharing the index
        are held while any block is open.
        """
        with self._lock:
            self._deferring += 1
        try:
            yield
        finally:
            with self._lock:
                self._deferring -= 1
                if self._deferring == 0:
                    try:
                        self.flush()
                    finally:
                        # What a subclass remembered for the block ends with
                        # it, even when nothing was held to commit.
                        self._on_flush()

    def flush(self) -> None:
        """Commit the held writes, in the order they were made."""
        with self._lock:
            if not self._held:
                return
            ops, self._held = self._held, []
            self._held_tables.clear()
            try:
                with self._store.transaction():
                    self._store.apply(ops)
            finally:
                self._on_flush()

    def _on_flush(self) -> None:
        """Called once the held writes have left memory, committed or not."""

    def _query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        sees_held_writes: bool = False,
        tables: tuple[str, ...] = (),
    ) -> list[Any]:
        """Run one read under the index's lock.

        Parameters
        ----------
        sees_held_writes : bool
            The caller has already accounted for the held writes that could
            change this read's answer, so they need not be committed first.
        tables : tuple[str, ...]
            The tables the read draws on. Held writes to other tables are
            then left held. Empty means the read did not say, and any held
            write a read could return is committed first.
        """
        with self._lock:
            if self._held_tables and not sees_held_writes:
                if (
                    not tables
                    or "*" in self._held_tables
                    or self._held_tables.intersection(tables)
                ):
                    self.flush()
            return self._store.query(sql, params)

    def _write(
        self, *ops: ProjectionOp, read_back: bool = True, tables: tuple[str, ...] = ()
    ) -> None:
        """Run *ops* in one transaction, or hold them if writes are deferred.

        Parameters
        ----------
        read_back : bool
            Whether any read through this index could return what *ops*
            write. ``False`` for a write nothing here reads, a hit counter
            say: it is then held until the block ends, and no read commits
            it early.
        tables : tuple[str, ...]
            The tables *ops* change, so that a read of other tables need not
            commit them. Empty means every read commits them first.
        """
        with self._lock:
            # A read-only store refuses the write; let it do so now.
            if not self._deferring or self._store.readonly:
                self.flush()
                with self._store.transaction():
                    self._store.apply(ops)
                return
            self._held.extend(ops)
            if read_back:
                self._held_tables.update(tables or ("*",))
            if len(self._held) >= _MAX_HELD_OPS:
                self.flush()
