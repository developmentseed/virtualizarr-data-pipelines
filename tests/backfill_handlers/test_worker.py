import pathlib
from unittest.mock import MagicMock

import pytest
from backfill_handlers import fork, fork_store, init, worker


def test_worker_writes_child_fork(
    s3_bucket: str,
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    lambda_context: MagicMock,
) -> None:
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))
    init.handler({}, lambda_context)
    fork_result = fork.handler(
        {
            "partition_id": "0",
            "manifest_uri": f"s3://{s3_bucket}/run/partitions/0.json",
            "run_prefix": f"s3://{s3_bucket}/run/",
        },
        lambda_context,
    )

    event = {
        "fork_in_uri": fork_result["fork_in_uri"],
        "forks_out_prefix": fork_result["forks_out_prefix"],
        "file_keys": ["0", "1", "2"],
    }
    result = worker.handler(event, lambda_context)

    assert result["child_fork_uri"].startswith(fork_result["forks_out_prefix"])
    assert len(fork_store.load_fork(result["child_fork_uri"])) > 0
    assert len(fork_store.list_forks(fork_result["forks_out_prefix"])) == 1


def test_a_retried_batch_overwrites_its_own_fork(
    s3_bucket: str,
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    lambda_context: MagicMock,
) -> None:
    """A retry of the same batch (Step Functions retry, or a re-invoke after a
    lost response) must replace its first attempt's fork, not leave it beside
    the new one for reduce to merge twice."""
    monkeypatch.delenv("ICECHUNK_BUCKET", raising=False)
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "repo"))
    init.handler({}, lambda_context)
    fork_result = fork.handler(
        {
            "partition_id": "0",
            "manifest_uri": f"s3://{s3_bucket}/run/partitions/0.json",
            "run_prefix": f"s3://{s3_bucket}/run/",
        },
        lambda_context,
    )
    base = {
        "fork_in_uri": fork_result["fork_in_uri"],
        "forks_out_prefix": fork_result["forks_out_prefix"],
    }

    first = worker.handler({**base, "file_keys": ["0", "1", "2"]}, lambda_context)
    retry = worker.handler({**base, "file_keys": ["0", "1", "2"]}, lambda_context)
    other = worker.handler({**base, "file_keys": ["3", "4", "5"]}, lambda_context)

    assert retry["child_fork_uri"] == first["child_fork_uri"]
    assert other["child_fork_uri"] != first["child_fork_uri"]
    assert len(fork_store.list_forks(fork_result["forks_out_prefix"])) == 2
