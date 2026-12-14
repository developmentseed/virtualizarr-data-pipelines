"""Virtual references carry the source object's modification time, so a read
of an object overwritten after it was parsed fails instead of returning the
new bytes at the old offsets.

The default stamp, the write time, misses an overwrite that lands between the
parse and the write. These tests place one there by setting the source's
modification time to a moment after it was stamped but before the write."""

import os
import time
from typing import Any

import icechunk
import numpy as np
import pytest
import zarr
from virtualizarr_processor.processor import (
    Processor,
    backfill_source,
    forward_source,
)

HOUR = 3600


def _set_mtime(path: str, seconds_ago: int) -> None:
    then = time.time() - seconds_ago
    os.utime(path, (then, then))


def _read(repo: icechunk.Repository, branch: str, index: int) -> Any:
    store = repo.readonly_session(branch).store
    return np.asarray(zarr.open_group(store, mode="r")["foo"][index])


def test_forward_reference_fails_after_its_source_is_overwritten() -> None:
    key = "2024-01-02"
    path = forward_source(key)
    _set_mtime(path, HOUR)
    processor = Processor()
    repo = processor.initialize_repo()
    session = repo.writable_session("main")
    assert processor.process_file(key, session)
    processor.commit_processed_files(session)

    assert _read(repo, "main", 1).size  # unchanged source reads fine

    _set_mtime(path, HOUR // 2)  # overwritten after the parse, before the write
    with pytest.raises(icechunk.IcechunkError, match="checksum .* has changed"):
        _read(repo, "main", 1)


def test_backfill_reference_fails_after_its_source_is_overwritten(
    backfill_repo: icechunk.Repository,
) -> None:
    processor = Processor()
    processor.initialize_backfill_store(backfill_repo)
    path = backfill_source(3)
    _set_mtime(path, HOUR)
    session = backfill_repo.writable_session("backfill")
    assert processor.process_backfill_file("3", session)  # type: ignore[arg-type]
    session.commit("write slot 3")

    assert (_read(backfill_repo, "backfill", 3) == 3).all()

    _set_mtime(path, HOUR // 2)
    with pytest.raises(icechunk.IcechunkError, match="checksum .* has changed"):
        _read(backfill_repo, "backfill", 3)
