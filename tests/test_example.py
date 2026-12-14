from datetime import datetime, timedelta, timezone
from typing import Any

import icechunk
import pytest
from icechunk import Repository, Session
from virtualizarr_processor.processor import Processor
from virtualizarr_processor.typing import VirtualizarrProcessor


def protocol_type_check(processor: VirtualizarrProcessor) -> None:
    assert processor


def test_follows_protocol() -> None:
    processor = Processor()
    protocol_type_check(processor=processor)


def test_initialize_repo() -> None:
    processor = Processor()
    result = processor.initialize_repo()
    assert isinstance(result, Repository)


def test_process_file(icechunk_session: Session) -> None:
    processor = Processor()
    result = processor.process_file(file_key="2024-01-02", session=icechunk_session)
    assert result


def test_commit_processed_files(icechunk_session: Session) -> None:
    processor = Processor()
    snapshot = processor.commit_processed_files(session=icechunk_session)
    assert isinstance(snapshot, str)


def test_garbage_collect() -> None:
    processor = Processor()
    expiry_time = datetime.now(timezone.utc) - timedelta(days=2)
    gcs = processor.garbage_collect(expiry_time=expiry_time)
    assert isinstance(gcs, icechunk.GCSummary)


def test_garbage_collect_bounds_manifest_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Icechunk's default lets 512 MiB of compressed manifests be in flight,
    which decode to several times that: more than the GC job's 2000 MB."""
    calls: list[dict[str, Any]] = []
    original = icechunk.Repository.garbage_collect

    def spy(self: Repository, *args: Any, **kwargs: Any) -> icechunk.GCSummary:
        calls.append(kwargs)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(icechunk.Repository, "garbage_collect", spy)
    Processor().garbage_collect(expiry_time=datetime.now(timezone.utc))

    assert calls[0]["max_compressed_manifest_mem_bytes"] == 128 * 1024 * 1024
