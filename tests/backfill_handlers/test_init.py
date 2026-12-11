import pathlib
from unittest.mock import MagicMock

import pytest
import zarr
from backfill_handlers import init
from virtualizarr_processor import backfill
from virtualizarr_processor.processor import Processor


def test_init_creates_backfill_branch(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    lambda_context: MagicMock,
) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))

    result = init.handler({}, lambda_context)

    assert isinstance(result["base_snapshot"], str) and result["base_snapshot"]


@pytest.fixture
def local_repo(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))


@pytest.mark.usefixtures("local_repo")
def test_init_refuses_an_existing_backfill_branch(lambda_context: MagicMock) -> None:
    """An existing branch is a run in progress or one that failed: starting
    over it would interleave two runs' writes, so it takes an explicit force."""
    first = init.handler({}, lambda_context)["base_snapshot"]

    with pytest.raises(backfill.BackfillBranchExistsError, match="force"):
        init.handler({}, lambda_context)

    assert Processor().open_backfill_repo().lookup_branch("backfill") == first


@pytest.mark.usefixtures("local_repo")
def test_init_with_force_starts_the_branch_again_from_main(
    lambda_context: MagicMock,
) -> None:
    init.handler({}, lambda_context)
    repo = Processor().open_backfill_repo()
    session = repo.writable_session("backfill")
    zarr.open_group(session.store, mode="a").create_group("abandoned")
    session.commit("half-finished run")

    result = init.handler({"force": True}, lambda_context)

    repo = Processor().open_backfill_repo()
    assert repo.lookup_branch("backfill") == result["base_snapshot"]
    group = zarr.open_group(repo.readonly_session("backfill").store, mode="r")
    assert "abandoned" not in group
