"""Out-of-order arrivals: insert at the axis end, sort before the commit.

`write_plan` plans a coordinate that belongs before the axis end as an
insert, which is written at the end because Zarr only grows an axis there.
`sort_append_dimension` moves the rows back into order inside the same
session, so no committed snapshot is ever out of order. It moves virtual
chunk references, never chunk bytes, and only rewrites the rows that
actually move.
"""

import pathlib

import numpy as np
import pytest
import xarray as xr
import zarr
from icechunk import Repository, Session
from icechunk.xarray import to_icechunk
from virtualizarr.manifests import ChunkManifest, ManifestArray
from virtualizarr_processor.processor import (
    APPEND_DIMENSION,
    Processor,
    reorderable,
    sort_append_dimension,
    store_append_dimension,
    write_plan,
)
from zarr.codecs import BytesCodec
from zarr.core.dtype import parse_data_type
from zarr.core.metadata import ArrayV3Metadata

Y, X = 2, 3


def virtual_row(chunks: pathlib.Path, date: str, value: float) -> xr.Dataset:
    """One file as a virtual dataset whose single chunk holds `value`.

    Keyed by value as well as date, so two rows never share backing bytes and
    each row's data identifies the file it came from.
    """
    chunks.mkdir(parents=True, exist_ok=True)
    path = (chunks / f"{date}-{value:g}.bin").resolve()
    data = np.full((1, Y, X), value, dtype="float32")
    path.write_bytes(data.tobytes())
    zdtype = parse_data_type(data.dtype, zarr_format=3)
    metadata = ArrayV3Metadata(
        shape=data.shape,
        data_type=zdtype,
        chunk_grid={"name": "regular", "configuration": {"chunk_shape": data.shape}},
        chunk_key_encoding={"name": "default"},
        fill_value=zdtype.default_scalar(),
        codecs=[BytesCodec()],
        attributes={},
        dimension_names=(APPEND_DIMENSION, "y", "x"),
        storage_transformers=None,
    )
    manifest = ChunkManifest(
        {"0.0.0": {"path": str(path), "offset": 0, "length": data.nbytes}}
    )
    variable = xr.Variable(
        data=ManifestArray(chunkmanifest=manifest, metadata=metadata),
        dims=[APPEND_DIMENSION, "y", "x"],
    )
    return xr.Dataset(
        {"foo": variable},
        coords={APPEND_DIMENSION: (APPEND_DIMENSION, [np.datetime64(date, "ns")])},
    )


def write(session: Session, dataset: xr.Dataset) -> str:
    """Write one file the way the reference processor does; return the mode."""
    plan = write_plan(dataset, store_append_dimension(session.store))
    plan.dataset.vz.to_icechunk(session.store, validate_containers=False, **plan.kwargs)
    return plan.mode


def axis(session: Session) -> list[str]:
    return [str(t)[:10] for t in store_append_dimension(session.store)]  # type: ignore[union-attr]


def row_values(session: Session) -> list[float]:
    dataset = xr.open_zarr(session.store, consolidated=False, zarr_format=3)
    return [float(row.max()) for row in dataset["foo"].values]


def committed(
    repo: Repository, rows: list[tuple[str, float]], chunks: pathlib.Path
) -> None:
    """Commit `rows` to `main` in the order given (assumed already ordered)."""
    session = repo.writable_session("main")
    for date, value in rows:
        write(session, virtual_row(chunks, date, value))
    session.commit("seed")


def test_sorting_an_ordered_axis_changes_nothing(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    committed(icechunk_repo, [("2024-01-01", 1), ("2024-01-02", 2)], tmp_path)
    session = icechunk_repo.writable_session("main")

    assert sort_append_dimension(session) == 0
    assert not session.has_uncommitted_changes


def test_a_jumbled_batch_commits_in_order_with_each_row_its_own_data(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    session = icechunk_repo.writable_session("main")
    assert write(session, virtual_row(tmp_path, "2024-01-03", 3)) == "create"
    assert write(session, virtual_row(tmp_path, "2024-01-01", 1)) == "insert"
    assert write(session, virtual_row(tmp_path, "2024-01-02", 2)) == "insert"
    # mid-session the axis is in arrival order: the sort must precede the commit
    assert axis(session) == ["2024-01-03", "2024-01-01", "2024-01-02"]

    Processor().commit_processed_files(session)

    snapshot = icechunk_repo.readonly_session("main")
    assert axis(snapshot) == ["2024-01-01", "2024-01-02", "2024-01-03"]
    assert row_values(snapshot) == [1, 2, 3]


def test_a_file_older_than_the_whole_store_lands_at_row_zero(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    committed(icechunk_repo, [("2024-06-01", 5), ("2024-06-02", 6)], tmp_path)
    session = icechunk_repo.writable_session("main")

    assert write(session, virtual_row(tmp_path, "2024-01-01", 1)) == "insert"
    Processor().commit_processed_files(session)

    snapshot = icechunk_repo.readonly_session("main")
    assert axis(snapshot) == ["2024-01-01", "2024-06-01", "2024-06-02"]
    assert row_values(snapshot) == [1, 5, 6]


def test_every_committed_snapshot_is_ordered(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    arrivals = [
        ("2024-01-04", 4),
        ("2024-01-01", 1),
        ("2024-01-03", 3),
        ("2024-01-02", 2),
    ]
    for date, value in arrivals:
        session = icechunk_repo.writable_session("main")
        write(session, virtual_row(tmp_path, date, value))
        Processor().commit_processed_files(session)

        snapshot = icechunk_repo.readonly_session("main")
        assert axis(snapshot) == sorted(axis(snapshot)), f"unordered after {date}"

    assert row_values(icechunk_repo.readonly_session("main")) == [1, 2, 3, 4]


def test_a_shallow_insertion_rewrites_only_the_rows_that_move(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    """Rows before the insertion point keep their chunk references untouched:
    rewriting them would make every sort cost as much as rewriting the store."""
    committed(
        icechunk_repo,
        [(f"2024-01-0{day}", day) for day in (1, 2, 3, 4, 6)],
        tmp_path,
    )
    session = icechunk_repo.writable_session("main")
    write(session, virtual_row(tmp_path, "2024-01-05", 5))  # appended at row 5

    assert sort_append_dimension(session) == 2  # rows 4 and 5 swap

    touched_rows = {index[0] for index in session.status().updated_chunks["/foo"]}
    assert touched_rows == {4, 5}
    assert row_values(session) == [1, 2, 3, 4, 5, 6]


def test_a_duplicate_coordinate_is_refused(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    """`write_plan` region-writes a coordinate already on the axis, so a
    duplicate means something bypassed it. No order makes the axis strictly
    increasing, and choosing a copy to drop would lose data."""
    session = icechunk_repo.writable_session("main")
    write(session, virtual_row(tmp_path, "2024-01-02", 2))
    write(session, virtual_row(tmp_path, "2024-01-01", 1))
    virtual_row(tmp_path, "2024-01-02", 9).vz.to_icechunk(
        session.store, append_dim=APPEND_DIMENSION, validate_containers=False
    )

    with pytest.raises(ValueError, match="duplicate"):
        sort_append_dimension(session)


def multi_row_chunk_store(session: Session) -> None:
    """A store whose `foo` packs two time steps per chunk: rows cannot move
    one at a time."""
    dataset = xr.Dataset(
        # int64 like synthetic_vds, so chunking is the only thing in the way
        {"foo": ((APPEND_DIMENSION, "y", "x"), np.ones((2, Y, X), dtype="int64"))},
        coords={
            APPEND_DIMENSION: np.array(
                ["2024-01-02", "2024-01-03"], dtype="datetime64[ns]"
            )
        },
    )
    to_icechunk(dataset, session, mode="w", encoding={"foo": {"chunks": (2, Y, X)}})


def test_reorderable_requires_one_row_per_chunk(
    icechunk_repo: Repository, tmp_path: pathlib.Path
) -> None:
    committed(icechunk_repo, [("2024-01-01", 1)], tmp_path)
    assert reorderable(icechunk_repo.readonly_session("main").store)

    session = icechunk_repo.writable_session("main")
    multi_row_chunk_store(session)
    assert not reorderable(session.store)


def test_sorting_a_store_with_multi_row_chunks_is_refused_before_moving_anything(
    icechunk_repo: Repository,
) -> None:
    session = icechunk_repo.writable_session("main")
    multi_row_chunk_store(session)
    coordinate = zarr.open_array(session.store, path=APPEND_DIMENSION)
    coordinate[:] = coordinate[:][::-1]  # put the axis out of order
    foo_before = zarr.open_array(session.store, path="foo")[:]

    with pytest.raises(ValueError, match="cannot be moved"):
        sort_append_dimension(session)
    assert (zarr.open_array(session.store, path="foo")[:] == foo_before).all()


def test_an_unplaceable_file_is_rejected_alone_before_it_is_written(
    icechunk_repo: Repository,
) -> None:
    """In a store that cannot be reordered, an out-of-order file fails on its
    own, before writing, instead of failing the whole batch's commit."""
    seed = icechunk_repo.writable_session("main")
    multi_row_chunk_store(seed)
    seed.commit("multi-row chunks")
    session = icechunk_repo.writable_session("main")

    assert not Processor().process_file("2024-01-01", session)

    # refused up front: an attempted write would have left changes behind
    assert not session.has_uncommitted_changes
