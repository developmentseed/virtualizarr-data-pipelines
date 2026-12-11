"""Chunk manifests are split along the append dimension.

Icechunk's default is one manifest per array, so every commit rewrites a
manifest holding every row the store has ever had: commit time and memory grow
with the store until the consumer runs out of memory. Split along the append
dimension, a commit rewrites only the manifests for the rows it touched.
"""

import pathlib

import icechunk
import pytest
from virtualizarr_processor.processor import (
    APPEND_DIMENSION,
    CHUNK_DIRECTORY_URL_PREFIX,
    Processor,
    repository_config,
    synthetic_vds,
)


def open_repo(
    path: pathlib.Path, config: icechunk.RepositoryConfig
) -> icechunk.Repository:
    return icechunk.Repository.open_or_create(
        storage=icechunk.local_filesystem_storage(str(path)),
        config=config,
        authorize_virtual_chunk_access={
            CHUNK_DIRECTORY_URL_PREFIX: icechunk.credentials.LocalFileSystemAccess
        },
    )


def write_days(repo: icechunk.Repository, days: int) -> str:
    snapshot = ""
    for day in range(1, days + 1):
        session = repo.writable_session("main")
        kwargs = {"append_dim": APPEND_DIMENSION} if day > 1 else {}
        synthetic_vds(f"2024-01-{day:02d}").vz.to_icechunk(
            session.store, validate_containers=False, **kwargs
        )
        snapshot = session.commit(f"day {day}")
    return snapshot


def test_no_manifest_holds_more_rows_than_the_split_size(
    tmp_path: pathlib.Path,
) -> None:
    repo = open_repo(tmp_path, repository_config(split_size=2))

    snapshot = write_days(repo, 7)

    refs = [f.num_chunk_refs for f in repo.list_manifest_files(snapshot)]
    assert len(refs) > 2  # several manifests per array, not one
    assert max(refs) <= 2


def test_an_append_rewrites_only_the_last_split(tmp_path: pathlib.Path) -> None:
    """The point of splitting: a commit's cost no longer grows with the store."""
    repo = open_repo(tmp_path, repository_config(split_size=2))
    before = {f.id for f in repo.list_manifest_files(write_days(repo, 6))}

    session = repo.writable_session("main")
    synthetic_vds("2024-01-07").vz.to_icechunk(
        session.store, validate_containers=False, append_dim=APPEND_DIMENSION
    )
    after = repo.list_manifest_files(session.commit("day 7"))

    written = [f for f in after if f.id not in before]
    assert written and all(f.num_chunk_refs == 1 for f in written)


def test_the_forward_repo_splits_manifests() -> None:
    config = Processor().initialize_repo().config
    assert config.manifest is not None and config.manifest.splitting is not None


def test_the_backfill_repo_splits_manifests(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path))
    config = Processor().open_backfill_repo().config
    assert config.manifest is not None and config.manifest.splitting is not None


def test_an_insert_sorts_into_place_across_manifest_splits(
    tmp_path: pathlib.Path,
) -> None:
    """Sorting an insert moves rows between splits: every row still resolves
    to its own data afterwards."""
    from test_sort_append_dimension import axis, row_values, virtual_row, write

    repo = open_repo(tmp_path / "repo", repository_config(split_size=2))
    session = repo.writable_session("main")
    for value, day in enumerate(("02", "03", "04", "05", "06"), start=2):
        write(session, virtual_row(tmp_path, f"2024-01-{day}", value))
    session.commit("days 2-6")

    session = repo.writable_session("main")
    assert write(session, virtual_row(tmp_path, "2024-01-01", 1)) == "insert"
    Processor().commit_processed_files(session)

    stored = repo.readonly_session("main")
    assert axis(stored) == [f"2024-01-0{day}" for day in range(1, 7)]
    assert row_values(stored) == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    refs = [f.num_chunk_refs for f in repo.list_manifest_files(stored.snapshot_id)]
    assert max(refs) <= 2
