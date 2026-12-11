"""Generic Icechunk fork/merge/promote helpers for backfill.

These operations are identical for every VirtualizarrProcessor implementation,
so they live here rather than on the Protocol. All were verified against
icechunk 1.1.14: a fresh writable session can merge forks created by an earlier
(now-discarded) session and commit, as long as the fork's base is a committed
branch-tip snapshot.
"""

import pickle
from collections.abc import Iterable
from typing import cast

from icechunk import IcechunkError, Repository


def create_fork(repo: Repository, *, branch: str = "backfill") -> bytes:
    """Open a fresh writable session on `branch` and return a pickled fork.

    The session is clean (init already committed), so the fork's base is the
    committed branch-tip snapshot. The single returned artifact is distributed
    to all workers, which each call fork() to make their own child.
    """
    session = repo.writable_session(branch)
    return pickle.dumps(session.fork())


def merge_and_commit(
    repo: Repository,
    child_fork_bytes: Iterable[bytes],
    *,
    branch: str = "backfill",
    message: str,
) -> str:
    """Open a fresh writable session, merge all child forks, and commit once.

    Forks are merged one at a time as `child_fork_bytes` yields them, so a
    caller passing a generator holds only the accumulating session and one
    child in memory, not every blob and every unpickled session of the
    partition. This is equivalent to merging them all at once: icechunk's
    variadic `Session.merge` is the same one-by-one loop.

    Returns the new tip snapshot id.
    """
    session = repo.writable_session(branch)
    for blob in child_fork_bytes:
        session.merge(pickle.loads(blob))
    # cast: pre-commit mypy runs without icechunk, so commit() is Any there and
    # warn_return_any flags a bare return. Do not remove.
    return cast(str, session.commit(message))


class BackfillBranchExistsError(RuntimeError):
    """The `backfill` branch exists, so another run is in progress or failed."""


def clear_branch(repo: Repository, *, branch: str = "backfill", force: bool) -> None:
    """Make way for `initialize_backfill_store` to create `branch`.

    A successful promote deletes the branch, so an existing one belongs to a
    run that is still going or one that failed. Starting over it would mix two
    runs' writes, so this refuses unless `force` is set, in which case the old
    branch is deleted and the new run starts again from `main`.
    """
    if branch not in repo.list_branches():
        return
    if not force:
        raise BackfillBranchExistsError(
            f"branch {branch!r} already exists at {repo.lookup_branch(branch)}: "
            "a backfill is still running or an earlier one failed. Redrive the "
            "failed execution to finish it, or start the new one with "
            '{"force": true} to discard that branch and start again from main.'
        )
    repo.delete_branch(branch)


class PromoteConflict(RuntimeError):
    """`target` has commits the backfill does not, so promoting would drop them."""


def promote(repo: Repository, *, source: str = "backfill", target: str = "main") -> str:
    """Fast-forward `target` to the current tip of `source`.

    Only a fast-forward: `target`'s tip must be in `source`'s history, which
    holds while nothing has committed to `target` since the backfill branched
    from it. Otherwise (a forward consumer enabled during the backfill, say)
    resetting would silently drop those commits from `target`, so this raises
    `PromoteConflict` and leaves both branches alone.

    The reset is conditional on `target` still being at the tip that was
    checked, so a commit landing between the check and the reset is refused
    too. Promoting again once `target` is at `source`'s tip changes nothing.

    Returns the snapshot `target` now points at.
    """
    target_tip = repo.lookup_branch(target)
    source_tip = repo.lookup_branch(source)
    if not any(s.id == target_tip for s in repo.ancestry(snapshot_id=source_tip)):
        raise PromoteConflict(
            f"{target} tip {target_tip} is not in the history of {source} "
            f"({source_tip}): {target} has commits made after the backfill "
            f"branched, and promoting would drop them. Bring those writes into "
            f"{source} (or re-run the backfill from the current {target}), "
            "then promote again."
        )
    try:
        repo.reset_branch(target, source_tip, from_snapshot_id=target_tip)
    except IcechunkError as error:
        if repo.lookup_branch(target) == target_tip:
            raise  # not a conflict: target never moved, so report the real error
        raise PromoteConflict(
            f"{target} moved from {target_tip} while promoting; nothing was "
            "changed. Check what committed to it, then promote again."
        ) from error
    return cast(str, source_tip)
