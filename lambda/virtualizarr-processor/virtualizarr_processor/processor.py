import logging
import os
import tempfile
from datetime import datetime, timedelta
from itertools import islice
from typing import Any, NamedTuple, cast

import icechunk
import numpy as np
import obstore
import xarray as xr
import zarr
from icechunk import ForkSession, Repository, Session
from virtualizarr.manifests import ChunkManifest, ManifestArray
from zarr.codecs import BytesCodec
from zarr.core.dtype import parse_data_type
from zarr.core.metadata import ArrayV3Metadata

logger = logging.getLogger(__name__)

CHUNK_DIR = os.path.realpath(tempfile.gettempdir())
CHUNK_DIRECTORY_URL_PREFIX = f"file://{CHUNK_DIR}/"

# Forward synthetic dataset: one time step per file, each a (Y, X) chunk.
FORWARD_Y, FORWARD_X = 2, 3

# Backfill synthetic dataset: N time steps, each a (Y, X) int32 chunk.
BACKFILL_N, BACKFILL_Y, BACKFILL_X = 6, 2, 3
BACKFILL_DTYPE = np.dtype("int32")

# The dimension forward processing extends. Every reference here goes through
# this name, so an implementation with a differently named axis only changes it.
APPEND_DIMENSION = "time"

# Rows of the append dimension per chunk manifest. Icechunk's default is one
# manifest per array, which every commit rewrites in full, so commit time and
# memory grow with the store until the consumer runs out of memory. Split, a
# commit rewrites only the manifests covering the rows it touched. A manifest
# holds about split_size x (chunk references per row) references; size it so
# that stays in the low hundreds of thousands.
MANIFEST_SPLIT_SIZE = 500

# Icechunk's GC default lets 512 MiB of compressed manifests be in flight,
# which decode to several times that: too close to the GC Batch job's
# 2000 MB (cdk/stack.py). A smaller budget only slows the walk; it never
# changes what is deleted.
GC_MAX_COMPRESSED_MANIFEST_MEM_BYTES = 128 * 1024 * 1024


def repository_config(
    split_size: int = MANIFEST_SPLIT_SIZE,
) -> icechunk.RepositoryConfig:
    """The configuration every handle on the store is opened with.

    Splits chunk manifests along `APPEND_DIMENSION` (see `MANIFEST_SPLIT_SIZE`)
    and registers the virtual chunk container. A new repository saves this
    configuration; opening an existing one with it applies it to that handle.

    A store written before splitting was configured keeps its unsplit
    manifests until they are rewritten, and the first commit to touch one
    rewrites it whole, which is the memory spike splitting avoids. Convert such
    a store once, from a machine with enough memory, before deploying:
    `repo.rewrite_manifests("Split manifests", branch="main")` on a repo
    opened with this configuration.
    """
    config = icechunk.RepositoryConfig.default()
    config.manifest = icechunk.ManifestConfig(
        splitting=icechunk.ManifestSplittingConfig.from_dict(
            {
                icechunk.ManifestSplitCondition.AnyArray(): {
                    icechunk.ManifestSplitDimCondition.DimensionName(
                        APPEND_DIMENSION
                    ): split_size
                }
            }
        )
    )
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            CHUNK_DIRECTORY_URL_PREFIX, icechunk.local_filesystem_store(CHUNK_DIR)
        )
    )
    return config


class WritePlan(NamedTuple):
    """How one file gets written.

    `plan.dataset.vz.to_icechunk(store, **plan.kwargs)`.
    """

    mode: str  # "create" | "region" | "append" | "insert"
    dataset: xr.Dataset
    kwargs: dict[str, Any]


def store_append_dimension(
    store: Any, dimension: str = APPEND_DIMENSION
) -> np.ndarray | None:
    """The coordinate values a store already holds along `dimension`, or None if
    it holds no data yet.

    Re-read for every file rather than cached: a write earlier in the same batch
    moves the axis that the next file has to see. A session reads its own
    uncommitted writes, so this stays correct mid-batch.
    """
    try:
        dataset = xr.open_zarr(store, consolidated=False, zarr_format=3)
    except Exception:
        # No group at all yet: a forward-only deployment before its first file.
        return None
    if dimension not in dataset.coords:
        return None
    return cast(np.ndarray, dataset[dimension].values)


def write_plan(
    dataset: xr.Dataset,
    existing: np.ndarray | None,
    dimension: str = APPEND_DIMENSION,
) -> WritePlan:
    """Choose between creating, region-writing, appending and inserting one file.

    The deciding questions are whether the store's axis already carries this
    file's coordinate, and if not, where the coordinate falls:

    * **region** -- the axis carries it, so the row exists and must be written
      in place. An append would add a second row with the same coordinate
      value, leaving the axis non-monotonic and the file stored twice. This is
      the normal case after a backfill: the store is declared at its full
      extent up front, so every coordinate inside that extent already has a
      (possibly empty) row waiting, and it is also how a re-delivered
      notification lands harmlessly.
    * **append** -- the coordinate is past every value on the axis, the normal
      forward case: the axis grows by a row at its end and stays in order.
    * **insert** -- the coordinate belongs before the axis end (before its
      start, or in a gap): a late or out-of-order arrival. Zarr only grows an
      axis at its end, so an insert is *written* exactly like an append, and
      `sort_append_dimension` then moves the row into place before the batch
      commits. That needs every array along the dimension to hold one row per
      chunk, so `Processor.process_file` refuses an insert into a store
      `reorderable` rejects, before writing it.
    * **create** -- there is no array at all yet, the first file of a
      forward-only deployment, where the write has to create the store.

    "Past every value" is measured against the axis maximum, not its last
    row: on an axis that is already out of order the two differ, and only the
    maximum guarantees an append lands in order.

    An implementation whose dataset carries variables without the append
    dimension (a static grid coordinate, say) has to drop them from the region
    dataset: `region="auto"` resolves a slice per dimension and has none to
    resolve for those. `plan.dataset` is the hook for that -- return the
    reduced dataset for the region mode and the full one for an append or
    insert, where having no append dimension means the already-written copies
    are left alone.
    """
    if existing is None:
        return WritePlan("create", dataset, {})
    coordinate = dataset[dimension].values[0]
    if bool((existing == coordinate).any()):
        return WritePlan("region", dataset, {"region": "auto"})
    if not existing.size or coordinate > existing.max():
        return WritePlan("append", dataset, {"append_dim": dimension})
    return WritePlan("insert", dataset, {"append_dim": dimension})


def _arrays_along(store: Any, dimension: str) -> list[tuple[str, zarr.Array, int]]:
    """Every array other than the coordinate itself that carries `dimension`,
    with the axis position it occupies."""
    root = zarr.open_group(store, mode="r", zarr_format=3)
    found = []
    for path, node in root.members(max_depth=None):
        if not isinstance(node, zarr.Array) or path == dimension:
            continue
        names = node.metadata.dimension_names or ()  # type: ignore[union-attr]
        if dimension in names:
            found.append((path, node, names.index(dimension)))
    return found


def reorderable(store: Any, dimension: str = APPEND_DIMENSION) -> bool:
    """Whether `sort_append_dimension` can reorder this store's rows: every
    array along `dimension` must hold one row per chunk, because a chunk is
    the unit a reference move relocates."""
    try:
        arrays = _arrays_along(store, dimension)
    except Exception:
        return True  # nothing written yet; there are no rows to move
    return all(array.chunks[axis] == 1 for _, array, axis in arrays)


def sort_append_dimension(session: Session, dimension: str = APPEND_DIMENSION) -> int:
    """Put the `dimension` axis back in ascending order, in place.

    An insert (see `write_plan`) is written at the axis end because Zarr only
    grows an axis there; this moves the rows into order afterwards. Run it
    inside the same session as those writes, before the commit (see
    `Processor.commit_processed_files`), so no snapshot ever holds an
    out-of-order axis.

    Rows move as chunk references through `Session.reindex_array`: no chunk
    bytes are read, and only rows at or after the first out-of-place row are
    rewritten, so a late file a few rows from the end rewrites a few rows.
    `reindex_array` still visits every stored chunk of each array, so a sort
    costs time proportional to the store's chunk count (roughly 5-10 us per
    chunk reference); it only runs when a batch is actually out of order.

    Returns the number of rows that moved: 0 when the axis is already in
    order, the common case, which returns before touching the session.

    Raises ValueError, before moving anything, when the axis holds a duplicate
    coordinate (no order is strictly increasing, and picking a copy to drop
    would lose data) or when an array packs several rows into one chunk
    (`reorderable` is False). `Processor.process_file` checks the latter per
    file, so this is a backstop.
    """
    try:
        coordinate = zarr.open_array(session.store, path=dimension, zarr_format=3)
    except Exception:
        return 0  # nothing written yet; there is no axis to sort
    # Raw encoded values: a single array shares one encoding, so their order is
    # the decoded order, and writing them back avoids re-encoding through xarray.
    values = np.asarray(coordinate[:])
    order = np.argsort(values, kind="stable")
    rows = np.arange(len(order))
    if np.array_equal(order, rows):
        return 0
    if np.unique(values).size != values.size:
        raise ValueError(
            f"{dimension!r} holds duplicate coordinates; no order makes it "
            "strictly increasing"
        )
    # Check every array before moving any: a half-permuted store is far worse
    # than a refused commit.
    arrays = _arrays_along(session.store, dimension)
    for path, array, axis in arrays:
        if array.chunks[axis] != 1:
            raise ValueError(
                f"{path!r} has {array.chunks[axis]} {dimension!r} rows per chunk, "
                "so its rows cannot be moved independently"
            )

    shift = int(np.argmax(order != rows))  # first row that changes
    old_to_new = np.empty_like(order)
    old_to_new[order] = rows

    for path, _, axis in arrays:

        def forward(position: Any, *, axis: int = axis) -> list[int] | None:
            row = position[axis]
            if old_to_new[row] == row:
                return None  # unmoved: leave the reference where it is
            target = list(position)
            target[axis] = int(old_to_new[row])
            return target

        def backward(position: Any, *, axis: int = axis) -> list[int] | None:
            # Where the chunk now at `position` comes from. Never None for a
            # row that keeps its chunk: None here clears the position.
            source = list(position)
            if source[axis] >= shift:
                source[axis] = int(order[source[axis]])
            return source

        session.reindex_array(f"/{path}", forward, backward)

    coordinate[shift:] = values[order[shift:]]
    return int((order != rows).sum())


def source_stamp(path: str) -> datetime:
    """The `last_updated_at` stamp for references to the object at `path`.

    Icechunk fails a read of a virtual chunk whose object was modified after
    this time. Take it before parsing the object: a stamp taken later (the
    default is the write time) misses an overwrite between the parse and the
    write, and reads would return the new bytes at the old offsets. Using the
    object's own modification time also keeps the stamp independent of the
    worker's clock. The second added covers Icechunk storing the stamp at
    seconds precision.

    A real processor heads the object in its own store, e.g. S3.
    """
    modified: datetime = obstore.head(obstore.store.LocalStore(), path)["last_modified"]
    return modified + timedelta(seconds=1)


def _put_once(path: str, data: bytes) -> str:
    """Write a synthetic source object unless it already exists.

    A real source object is in its bucket before the pipeline sees it and is
    not rewritten by reading it. Rewriting here would move its modification
    time, which the references written from it are stamped with.
    """
    if not os.path.exists(path):
        obstore.put(obstore.store.LocalStore(), path, data)
    return path


def forward_source(file_key: str) -> str:
    """The synthetic source object for a forward file key."""
    arr = np.repeat([[1, 2]], 3, axis=1).reshape(1, FORWARD_Y, FORWARD_X)
    return _put_once(f"{CHUNK_DIR}/forward_{file_key}", arr.tobytes())


def backfill_source(t: int) -> str:
    """The synthetic source object for backfill time index t."""
    buf = np.full((1, BACKFILL_Y, BACKFILL_X), t, dtype=BACKFILL_DTYPE).tobytes()
    return _put_once(f"{CHUNK_DIR}/backfill_slice_{t}", buf)


def synthetic_vds(date: str) -> xr.Dataset:
    """One file as a virtual dataset: a single (Y, X) chunk on a leading
    `time` dimension.

    The data variable carries the append dimension rather than only the
    coordinate carrying it, so a file whose coordinate is already on the axis
    has a row to be written into by `region="auto"`. This matches the shape
    `initialize_backfill_store` declares.
    """
    filepath = forward_source(date)
    arr = np.repeat([[1, 2]], 3, axis=1).reshape(1, FORWARD_Y, FORWARD_X)
    shape = arr.shape
    dtype = arr.dtype
    manifest = ChunkManifest(
        {"0.0.0": {"path": filepath, "offset": 0, "length": arr.nbytes}}
    )
    zdtype = parse_data_type(dtype, zarr_format=3)
    metadata = ArrayV3Metadata(
        shape=shape,
        data_type=zdtype,
        chunk_grid={
            "name": "regular",
            "configuration": {"chunk_shape": shape},
        },
        chunk_key_encoding={"name": "default"},
        fill_value=zdtype.default_scalar(),
        codecs=[BytesCodec()],
        attributes={},
        dimension_names=(APPEND_DIMENSION, "y", "x"),
        storage_transformers=None,
    )
    ma = ManifestArray(
        chunkmanifest=manifest,
        metadata=metadata,
    )
    foo = xr.Variable(
        data=ma, dims=[APPEND_DIMENSION, "y", "x"], encoding={"scale_factor": 2}
    )
    vds = xr.Dataset(
        {"foo": foo},
        coords={
            APPEND_DIMENSION: (
                APPEND_DIMENSION,
                [np.datetime64(date)],
            )  # Single time point
        },
    )
    return vds


class Processor:
    def __init__(self) -> None:
        # Parsed datasets for the current batch, by file key. A batch rewritten
        # after a mid-write failure (see the consumer handler) writes the same
        # files again into a fresh session; this lets it skip re-parsing them.
        self._parsed: dict[str, tuple[xr.Dataset, datetime]] = {}

    def initialize_repo(self) -> Repository:
        storage = icechunk.in_memory_storage()
        repo = icechunk.Repository.open_or_create(
            storage=storage,
            config=repository_config(),
            authorize_virtual_chunk_access={
                CHUNK_DIRECTORY_URL_PREFIX: icechunk.credentials.LocalFileSystemAccess
            },
        )
        # Get only up to 2 commits to check if the repository is new
        history = list(islice(repo.ancestry(branch="main"), 2))
        if len(history) == 1:
            session = repo.writable_session("main")
            vds = synthetic_vds("2024-01-01")
            vds.vz.to_icechunk(session.store, validate_containers=False)
            session.commit(message="Initialization")
        return repo

    def initialize_session(self, repo: Repository) -> Session:
        session = repo.writable_session("main")
        return session

    def process_file(self, file_key: str, session: Session) -> bool:
        """Write one file into `main`, creating, region-writing or appending.

        Which of the three depends on the file: one whose coordinate is already
        on the store's axis is written in place, one that is not extends the
        axis by a row. `write_plan` holds the reasoning.

        An insert (a late or out-of-order file) is written at the axis end and
        sorted into place at commit, unless the store cannot be reordered: then
        it is refused here, before anything is written, so it fails alone
        instead of failing the batch's commit.

        Returns False for a failure before the write starts (parsing, planning,
        the insert check), which leaves the session untouched. A failure during
        the write raises instead: the session may already hold part of the
        file, and the caller has to discard it rather than commit it.
        """
        try:
            parsed = self._parsed.get(file_key)
            if parsed is None:
                stamp = source_stamp(forward_source(file_key))  # before parsing
                parsed = self._parsed[file_key] = (synthetic_vds(file_key), stamp)
            vds, stamp = parsed
            plan = write_plan(vds, store_append_dimension(session.store))
            if plan.mode == "insert" and not reorderable(session.store):
                raise ValueError(
                    f"{file_key}: {APPEND_DIMENSION} "
                    f"{vds[APPEND_DIMENSION].values[0]} belongs before the axis "
                    "end and this store packs several rows per chunk, so it "
                    "cannot be sorted into place"
                )
        except Exception:
            logger.exception("process_file failed for %s", file_key)
            return False
        logger.info("%s: %s write to main", file_key, plan.mode)
        # Outside the try: once the write starts, a failure may leave part of
        # it in the session, so it must propagate rather than read as False.
        plan.dataset.vz.to_icechunk(
            session.store,
            validate_containers=False,
            last_updated_at=stamp,
            **plan.kwargs,
        )
        return True

    def commit_processed_files(self, session: Session) -> str:
        """Sort the append axis, then commit the batch as one snapshot.

        The sort belongs here, on every commit: an out-of-order axis that
        reached a snapshot would be visible to readers, with no later chance
        to hide it.
        """
        moved = sort_append_dimension(session)
        if moved:
            logger.info("Sorted %d %s row(s) into place", moved, APPEND_DIMENSION)
        snapshot = session.commit(message=f"Update {session.snapshot_id}")
        self._parsed.clear()
        return str(snapshot)

    def initialize_backfill_store(self, repo: Repository) -> str:
        repo.create_branch("backfill", repo.lookup_branch("main"))
        session = repo.writable_session("backfill")
        root = zarr.open_group(session.store, mode="a")
        root.create_array(
            "foo",
            shape=(BACKFILL_N, BACKFILL_Y, BACKFILL_X),
            chunks=(1, BACKFILL_Y, BACKFILL_X),
            dtype=BACKFILL_DTYPE,
            serializer=BytesCodec(),
            compressors=None,
            filters=None,
            dimension_names=("time", "y", "x"),
        )
        time_coord = root.create_array(
            "time",
            shape=(BACKFILL_N,),
            chunks=(BACKFILL_N,),
            dtype="int64",
            dimension_names=("time",),
        )
        time_coord[:] = np.arange(BACKFILL_N)
        return cast(str, session.commit("Initialize backfill shape"))

    def open_backfill_repo(self) -> Repository:
        # Reference impl storage config, read from the environment:
        #   ICECHUNK_BUCKET  - if set, use S3 storage (Lambda); IAM creds via from_env
        #   ICECHUNK_PREFIX  - S3 key prefix (optional)
        #   ICECHUNK_REGION  - S3 region (optional)
        #   ICECHUNK_LOCAL_PATH - filesystem repo path when no bucket (tests)
        bucket = os.environ.get("ICECHUNK_BUCKET")
        if bucket:
            storage = icechunk.s3_storage(
                bucket=bucket,
                prefix=os.environ.get("ICECHUNK_PREFIX"),
                region=os.environ.get("ICECHUNK_REGION"),
                from_env=True,
            )
        else:
            storage = icechunk.local_filesystem_storage(
                os.environ["ICECHUNK_LOCAL_PATH"]
            )
        return icechunk.Repository.open_or_create(
            storage=storage,
            config=repository_config(),
            authorize_virtual_chunk_access={
                CHUNK_DIRECTORY_URL_PREFIX: icechunk.credentials.LocalFileSystemAccess
            },
        )

    def _backfill_slice_vds(self, t: int) -> xr.Dataset:
        """A one-time-step virtual dataset for backfill index t, carrying the
        matching `time` coordinate so to_icechunk(region="auto") can place it."""
        # Synthetic reference only: each slice has its own local source chunk.
        # These accumulate under CHUNK_DIR; a real Processor references existing
        # source files (e.g. in S3) and does not create per-slice temp files.
        filepath = backfill_source(t)
        nbytes = BACKFILL_Y * BACKFILL_X * BACKFILL_DTYPE.itemsize
        manifest = ChunkManifest(
            {"0.0.0": {"path": filepath, "offset": 0, "length": nbytes}}
        )
        zdtype = parse_data_type(BACKFILL_DTYPE, zarr_format=3)
        metadata = ArrayV3Metadata(
            shape=(1, BACKFILL_Y, BACKFILL_X),
            data_type=zdtype,
            chunk_grid={
                "name": "regular",
                "configuration": {"chunk_shape": (1, BACKFILL_Y, BACKFILL_X)},
            },
            chunk_key_encoding={"name": "default"},
            fill_value=zdtype.default_scalar(),
            codecs=[BytesCodec()],
            attributes={},
            dimension_names=("time", "y", "x"),
            storage_transformers=None,
        )
        ma = ManifestArray(chunkmanifest=manifest, metadata=metadata)
        return xr.Dataset(
            {"foo": xr.Variable(("time", "y", "x"), ma)},
            coords={"time": ("time", [t])},
        )

    def process_backfill_file(self, file_key: str, fork: ForkSession) -> bool:
        try:
            # Synthetic keys are the integer time index as a string ("0".."5").
            # A real processor parses the source file for its own coordinate.
            t = int(file_key)
            stamp = source_stamp(backfill_source(t))  # before parsing
            self._backfill_slice_vds(t).vz.to_icechunk(
                fork.store,
                region="auto",
                validate_containers=False,
                last_updated_at=stamp,
            )
            return True
        except Exception:
            # Catch parse/region errors and I/O failures from to_icechunk, but log
            # the real cause first — otherwise the worker only reports a generic
            # "process_backfill_file failed" and the underlying error is lost.
            # A real (network-reading) processor should also retry the granule read
            # here with backoff, since transient object-store / auth throttling under
            # a large backfill's concurrency is otherwise fatal. logger.exception
            # includes the traceback.
            logger.exception("process_backfill_file failed for %s", file_key)
            return False

    def garbage_collect(self, expiry_time: datetime) -> icechunk.GCSummary:
        repo = self.initialize_repo()
        repo.expire_snapshots(older_than=expiry_time)
        return repo.garbage_collect(
            delete_object_older_than=expiry_time,
            max_compressed_manifest_mem_bytes=GC_MAX_COMPRESSED_MANIFEST_MEM_BYTES,
        )
