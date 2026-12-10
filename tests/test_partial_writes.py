"""A file whose write fails partway must not leave anything in the commit.

The reference processor's write is not atomic per file: a write that raises
after some arrays are updated leaves the session holding a partial slot. The
consumer rebuilds the batch on a fresh session without that file.
"""

import json
import pathlib
import sys
from unittest.mock import MagicMock, patch

import icechunk
import numpy as np
import xarray as xr
from test_sort_append_dimension import virtual_row
from virtualizarr_processor import processor as processor_module
from virtualizarr_processor.processor import APPEND_DIMENSION, Processor

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "lambda"))

from process_messages.handler import handler  # noqa: E402


def sqs_event(keys: list[str]) -> dict:
    return {
        "Records": [
            {
                "messageId": f"msg-{i:03d}",
                "receiptHandle": f"r-{i}",
                "body": json.dumps(
                    {
                        "Records": [
                            {"s3": {"bucket": {"name": "b"}, "object": {"key": key}}}
                        ]
                    }
                ),
                "attributes": {},
                "messageAttributes": {},
                "md5OfBody": "x",
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:1:q",
                "awsRegion": "us-east-1",
            }
            for i, key in enumerate(keys)
        ]
    }


def test_a_mid_write_failure_leaves_nothing_of_that_file_in_the_commit(
    icechunk_repo: icechunk.Repository, tmp_path: pathlib.Path
) -> None:
    seed = icechunk_repo.writable_session("main")
    Processor().process_file("2024-01-01", seed)
    seed.commit("seed")

    real_synthetic_vds = processor_module.synthetic_vds
    parsed: list[str] = []

    def files(key: str) -> xr.Dataset:
        parsed.append(key)
        # float32 where the store holds int64: the write fails partway through,
        # after the axis has already been touched.
        if key == "bad":
            return virtual_row(tmp_path, "2024-01-05", 9.0)
        return real_synthetic_vds(key)

    with (
        patch.object(processor_module, "synthetic_vds", side_effect=files),
        patch.object(Processor, "initialize_repo", return_value=icechunk_repo),
    ):
        response = handler(sqs_event(["2024-01-02", "bad", "2024-01-03"]), MagicMock())

    assert response == {"batchItemFailures": [{"itemIdentifier": "msg-001"}]}
    stored = xr.open_zarr(
        icechunk_repo.readonly_session("main").store,
        consolidated=False,
        zarr_format=3,
    )
    assert list(stored[APPEND_DIMENSION].values) == [
        np.datetime64(f"2024-01-0{day}", "ns") for day in (1, 2, 3)
    ]
    assert stored["foo"].values.any(axis=(1, 2)).all()  # every row resolves
    # the rewrite after the failure reused the parse of 2024-01-02
    assert parsed == ["2024-01-02", "bad", "2024-01-03"]
