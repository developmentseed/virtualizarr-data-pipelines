from __future__ import annotations

from datetime import datetime
from typing import Protocol, runtime_checkable

import icechunk
from icechunk import ForkSession, Repository, Session


@runtime_checkable
class VirtualizarrProcessor(Protocol):
    def initialize_repo(self) -> Repository:
        """
        Initialize an Icechunk Store with the necessary structure and return
        a Repository handle.

        This store should have a dimension that can be used with an append function.

        Open it with chunk manifests split along that dimension: Icechunk's
        default is one manifest per array, which every commit rewrites in full,
        so commits grow with the store until the consumer runs out of memory.
        The reference implementation's `repository_config` shows how.

        Parameters
        ----------

        Returns
        -------
        Repository
            An Icechunk Repository.
        """
        ...

    def initialize_session(self, repo: Repository) -> Session:
        """
        Initialize an Icechunk writable Session.

        Parameters
        ----------
            repo: An Icechunk Repository.
        Returns
        -------
        Session
            An Icechunk writable Session.
        """
        ...

    def process_file(self, file_key: str, session: Session) -> bool:
        """
        Uses a Virtualizarr parser to parse the file, manipulate the resulting
        ManifestStore and add it to the Icechunk store

        The write is not always an append. A store declared at its full extent
        up front -- the normal state after a backfill -- already holds a
        (possibly empty) row for every coordinate inside that extent, and a
        re-delivered notification is a file the store already carries. Appending
        either of those adds a second row with the same coordinate value,
        leaving the axis non-monotonic and the file stored twice; they have to
        be written in place with `region="auto"` instead. A coordinate past the
        axis end is an append, and only an absent array is a create.

        Arrival order is not guaranteed, so a coordinate the axis does not
        carry can belong before the axis end (an insert). The implementation
        must leave the axis ordered by the time `commit_processed_files`
        commits: the reference implementation writes an insert at the axis end
        and sorts at commit (`sort_append_dimension`), and refuses such
        a file up front when the store cannot be reordered (`reorderable`).

        Pass `last_updated_at` to `to_icechunk`: the source object's
        modification time, read before parsing it (see `source_stamp`). Reads
        of a reference then fail once its object is overwritten, including an
        overwrite between the parse and the write, which the default stamp
        (the write time) misses.

        Choosing between the modes is left to the implementation rather than
        expressed as separate Protocol methods, because how a dataset is
        reshaped for a region write depends on the dataset. The reference
        implementation's `write_plan` and `store_append_dimension` in
        `virtualizarr_processor.processor` are a worked example.

        Parameters
        ----------
            file_key: The full key path to the source file.
            session: The Icechunk writable Session to use for adding the file.
        Returns
        -------
        bool
            True if file was successfully processed. False if it failed
            before anything was written, leaving the session untouched.

        Raises
        ------
        Exception
            If the write itself fails. The session may then hold part of the
            file, so the caller must not commit it: the consumer discards the
            session and rewrites the batch on a fresh one without this file.
        """
        ...

    def commit_processed_files(self, session: Session) -> str:
        """
        Commits the updates made by one or multiple calls to process_file

        Every committed snapshot is visible to readers, so the append axis must
        be in order before the commit; the reference implementation sorts it
        here with `sort_append_dimension`.

        Parameters
        ----------
            session: The Icechunk writable Session used with process_file.
        Returns
        -------
        str
            A snapshot id of the commit.
        """
        ...

    def initialize_backfill_store(self, repo: Repository) -> str:
        """
        Create the `backfill` branch off the current `main` tip and build the
        full-shape array(s) and coordinates (metadata only), commit, and return
        the base snapshot id.

        The store is declared at its full extent up front because backfill writes
        disjoint regions via region writes rather than appending. It also writes
        the coordinate arrays (e.g. `time`) that region writes rely on to align
        each per-file virtual dataset to the correct position. The session MUST
        have no uncommitted changes after this returns, so that forks taken from
        a fresh session share the committed branch-tip snapshot as their base.

        The `backfill` branch must not already exist. This method is intended to
        be called exactly once per backfill run; the Init handler removes a
        leftover branch first only when the execution is started with force
        (see `backfill.clear_branch`).

        Parameters
        ----------
            repo: An Icechunk Repository (durable storage; not in-memory).
        Returns
        -------
        str
            The base snapshot id of the committed full-shape store.
        """
        ...

    def open_backfill_repo(self) -> Repository:
        """
        Open (or create) the durable backfill repository.

        Storage is chosen by the implementation (e.g. S3 in a deployed Lambda,
        local filesystem in tests). Must use durable, shared storage — a pickled
        ForkSession cannot resolve its base snapshot from in-memory storage.
        Uses open_or_create semantics so the `main` branch exists for
        initialize_backfill_store to branch off. Use the same manifest
        splitting as `initialize_repo`, so the backfilled store is split when
        forward processing takes it over.

        Returns
        -------
        Repository
            An Icechunk Repository backed by durable storage.
        """
        ...

    def process_backfill_file(self, file_key: str, fork: ForkSession) -> bool:
        """
        Write a per-file virtual dataset into the fork's store via
        `vz.to_icechunk(store, region="auto")`, which aligns the dataset to its
        target position by coordinate, with `last_updated_at` set from the
        source object's modification time as in `process_file`. Must NOT
        commit.

        Parameters
        ----------
            file_key: The full key path to the source file.
            fork: An Icechunk ForkSession to write references into.
        Returns
        -------
        bool
            True if the file was successfully processed.
        """
        ...

    def garbage_collect(self, expiry_time: datetime) -> icechunk.GCSummary:
        """
        Run Icechunk garbage collection and snapshot removal.

        Parameters
        ----------
            repo: And Icechunk Repository.
            expiry_time: Remove snapshots older than this time.
        Returns
        -------
        GCSummary
        """
        ...

    # def cron_processing(self, store: IcechunkStore) -> str:
    # """
    # Variable level operations that need to be run periodically and then
    # released as a tag.

    # Parameters
    # ----------
    # store: And Icechunk store.
    # Returns
    # -------
    # str
    # """
    # ...
