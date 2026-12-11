import pathlib
from unittest.mock import MagicMock

import icechunk
import pytest
import zarr
from backfill_handlers import init, promote
from virtualizarr_processor import backfill
from virtualizarr_processor.processor import Processor


def test_promote_moves_main_to_backfill_tip(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    lambda_context: MagicMock,
) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))
    init.handler({}, lambda_context)

    result = promote.handler({}, lambda_context)

    assert result["promoted"] is True
    repo = Processor().open_backfill_repo()
    assert repo.lookup_branch("main") == result["snapshot"]


@pytest.fixture
def local_repo(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))


@pytest.mark.usefixtures("local_repo")
def test_promote_deletes_the_backfill_branch(lambda_context: MagicMock) -> None:
    """So an existing branch always means a run in progress or a failed one,
    and the next backfill starts without needing force."""
    tip = init.handler({}, lambda_context)["base_snapshot"]

    promote.handler({}, lambda_context)

    repo = Processor().open_backfill_repo()
    assert repo.lookup_branch("main") == tip
    assert "backfill" not in repo.list_branches()
    backfill.clear_branch(repo, force=False)  # the next run is not blocked


@pytest.mark.usefixtures("local_repo")
def test_a_retried_promote_finds_its_work_done(lambda_context: MagicMock) -> None:
    """A retry after a promote that landed (its response lost, say) finds no
    branch. That means the promote already happened, not that it failed."""
    init.handler({}, lambda_context)
    promote.handler({}, lambda_context)
    main = Processor().open_backfill_repo().lookup_branch("main")

    assert promote.handler({}, lambda_context)["promoted"] is True
    assert Processor().open_backfill_repo().lookup_branch("main") == main


@pytest.mark.usefixtures("local_repo")
def test_promote_keeps_a_branch_that_moved_past_what_it_promoted(
    lambda_context: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A forced Init of another run can replace the branch during the promote;
    that run's branch must not be deleted under it."""
    init.handler({}, lambda_context)
    real_promote = backfill.promote

    def promote_then_branch_moves(repo: icechunk.Repository) -> str:
        promoted = real_promote(repo)
        session = repo.writable_session("backfill")
        zarr.open_group(session.store, mode="a").create_group("next-run")
        session.commit("another run")
        return promoted

    monkeypatch.setattr(backfill, "promote", promote_then_branch_moves)

    promote.handler({}, lambda_context)

    assert "backfill" in Processor().open_backfill_repo().list_branches()
