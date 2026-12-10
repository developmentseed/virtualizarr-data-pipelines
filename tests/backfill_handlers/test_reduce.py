import pathlib
from unittest.mock import MagicMock

import icechunk
import pytest
from backfill_handlers import fork, init, reduce, worker


def test_reduce_commits_all_worker_forks(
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
    base = {
        "fork_in_uri": fork_result["fork_in_uri"],
        "forks_out_prefix": fork_result["forks_out_prefix"],
    }
    worker.handler({**base, "file_keys": ["0", "1", "2"]}, lambda_context)
    worker.handler({**base, "file_keys": ["3", "4", "5"]}, lambda_context)

    result = reduce.handler(
        {"partition_id": "0", "forks_out_prefix": fork_result["forks_out_prefix"]},
        lambda_context,
    )

    assert isinstance(result["tip"], str) and result["tip"]
    assert result["partition_id"] == "0"


def test_reduce_loads_each_fork_only_after_merging_the_last(
    s3_bucket: str,
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    lambda_context: MagicMock,
) -> None:
    """The handler streams forks from S3 into the merge: a fork is downloaded
    only once the previous one has been merged, so a partition of any size
    holds one blob at a time."""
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
    for keys in (["0", "1"], ["2", "3"], ["4", "5"]):
        worker.handler({**base, "file_keys": keys}, lambda_context)

    merged = [0]
    real_merge = icechunk.Session.merge

    def counting_merge(self: icechunk.Session, *others: icechunk.ForkSession) -> None:
        real_merge(self, *others)
        merged[0] += len(others)

    monkeypatch.setattr(icechunk.Session, "merge", counting_merge)
    loaded = [0]
    real_load = reduce.fork_store.load_fork

    def checked_load(uri: str) -> bytes:
        assert merged[0] == loaded[0], "a fork was loaded before the last merged"
        loaded[0] += 1
        blob: bytes = real_load(uri)
        return blob

    monkeypatch.setattr(reduce.fork_store, "load_fork", checked_load)

    reduce.handler(
        {"partition_id": "0", "forks_out_prefix": fork_result["forks_out_prefix"]},
        lambda_context,
    )

    assert loaded[0] == merged[0] == 3
