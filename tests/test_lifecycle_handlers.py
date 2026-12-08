"""The initialize and garbage-collect handlers must surface their failures.

Both run where a swallowed exception reads as success: initialize as a
CloudFormation custom resource (a deploy that "succeeds" with no store) and
garbage collection as an AWS Batch job (exit 0 defeats the job's retry
policy and any failure monitoring).
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
from garbage_collect.handler import handler as gc_handler
from initialize.handler import handler as initialize_handler


@patch("initialize.handler.Processor")
def test_initialize_failure_propagates(MockProcessor: MagicMock) -> None:
    MockProcessor.return_value.initialize_repo.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        initialize_handler({"RequestType": "Create"}, MagicMock())


@patch("initialize.handler.Processor")
def test_initialize_runs_on_async_trigger_without_request_type(
    MockProcessor: MagicMock,
) -> None:
    # The TriggerOnce custom resource invokes the Lambda with an empty payload.
    initialize_handler({}, MagicMock())

    MockProcessor.return_value.initialize_repo.assert_called_once()


@patch("initialize.handler.Processor")
def test_initialize_does_nothing_on_custom_resource_delete(
    MockProcessor: MagicMock,
) -> None:
    # Stack teardown must not touch the store, and must not be able to fail
    # on it: a raising Delete handler blocks `cdk destroy`.
    initialize_handler({"RequestType": "Delete"}, MagicMock())

    MockProcessor.return_value.initialize_repo.assert_not_called()


@patch("garbage_collect.handler.Processor")
def test_garbage_collect_failure_propagates(MockProcessor: MagicMock) -> None:
    MockProcessor.return_value.garbage_collect.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        gc_handler()


def _expiry_age(MockProcessor: MagicMock) -> timedelta:
    expiry_time: datetime = MockProcessor.return_value.garbage_collect.call_args.kwargs[
        "expiry_time"
    ]
    return datetime.now(timezone.utc) - expiry_time


@patch("garbage_collect.handler.Processor")
def test_garbage_collect_expiry_defaults_to_5_days(
    MockProcessor: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GC_EXPIRY_DAYS", raising=False)

    gc_handler()

    assert abs(_expiry_age(MockProcessor) - timedelta(days=5)) < timedelta(minutes=1)


@patch("garbage_collect.handler.Processor")
def test_garbage_collect_expiry_reads_gc_expiry_days(
    MockProcessor: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GC_EXPIRY_DAYS", "7")

    gc_handler()

    assert abs(_expiry_age(MockProcessor) - timedelta(days=7)) < timedelta(minutes=1)
