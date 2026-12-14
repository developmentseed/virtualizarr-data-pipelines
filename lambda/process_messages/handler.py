"""Forward ingest: a batch is one Icechunk commit, with two failure modes.

Every record in a batch writes into a single shared session, and nothing is
durable until that session commits at the end. That asymmetry decides how each
kind of failure is reported:

* **one file fails** -- the rest of the batch still commits, so those files are
  genuinely stored and only the failed message needs to come back. It is
  returned as a batch item failure, and SQS redelivers just that one.

  A file can fail before touching the session (`process_file` returns False)
  or partway through its write (`process_file` raises). In the second case
  the session may hold part of that file, so it is discarded: the batch is
  rewritten on a fresh session without the failed file, and only a session
  that every surviving write went into cleanly is ever committed.
* **the commit fails** -- nothing is durable, including the files that wrote
  without complaint. The handler raises, Lambda records the invocation as
  failed, and SQS redelivers every message in the batch.

The ordering is what makes the first case honest: the failure list is only ever
returned *after* a successful commit. Reporting per-record success before the
commit would delete messages for files that were never stored, which is what an
earlier version of this handler did.

A redelivered batch re-runs against a fresh session, which is safe because
`write_plan` recomputes each cycle's placement from the axis it finds: a cycle
another invocation has since written comes back as a region write, not an append.
"""

import json
from typing import Any

from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.logging import utils
from aws_lambda_powertools.utilities.batch.types import (
    PartialItemFailureResponse,
    PartialItemFailures,
)
from aws_lambda_powertools.utilities.data_classes import SQSEvent
from aws_lambda_powertools.utilities.typing import LambdaContext
from icechunk import Repository, Session
from virtualizarr_processor.processor import Processor

logger = Logger()
tracer = Tracer()

# The processor reports a per-file failure by returning False and logging the
# real cause through its own module logger, which is not in Powertools'
# structured format by default and is easy to miss. Adopting it here puts those
# tracebacks in the same JSON stream as everything else.
utils.copy_config_to_registered_loggers(source_logger=logger)


def notification_key(body: str) -> str | None:
    """The object key an S3 notification names, or None if it names none.

    Unwraps the SNS envelope when the queue is subscribed to a topic. A body
    that is not JSON raises, and is reported as that record's failure.
    """
    message = json.loads(body)
    if "Message" in message:
        message = json.loads(message["Message"])
    s3 = message.get("Records", [{}])[0].get("s3", {})
    bucket = s3.get("bucket", {}).get("name")
    key = s3.get("object", {}).get("key")
    if not (key and bucket):
        logger.warning("Notification carried no S3 object; nothing to write")
        return None
    logger.info("Process file", extra={"bucket": bucket, "key": key})
    return str(key)


@tracer.capture_method
def write_batch(
    processor: Processor, repo: Repository, files: list[tuple[str, str]]
) -> tuple[Session, set[str]]:
    """Write `(message_id, file_key)` pairs into one session; return the session
    and the message ids that failed.

    `process_file` returning False means the file failed without touching the
    session. Raising means the session may already hold part of the file's
    write, so the session cannot be committed: it is discarded and the batch
    is rewritten from the start on a fresh one, skipping every file that has
    failed so far. Each restart excludes one more file, so this ends; only a
    batch with a mid-write failure pays for the rewrite.
    """
    failed: set[str] = set()
    while True:
        session = processor.initialize_session(repo=repo)
        for message_id, file_key in files:
            if message_id in failed:
                continue
            try:
                written = processor.process_file(file_key=file_key, session=session)
            except Exception:
                logger.exception(
                    "File failed partway through its write; rewriting the batch "
                    "on a fresh session without it",
                    extra={"message_id": message_id, "file_key": file_key},
                )
                failed.add(message_id)
                break
            if not written:
                logger.error(
                    "File failed; its message will be returned to the queue",
                    extra={"message_id": message_id, "file_key": file_key},
                )
                failed.add(message_id)
        else:
            return session, failed


@logger.inject_lambda_context()
@tracer.capture_lambda_handler
def handler(event: Any, context: LambdaContext) -> PartialItemFailureResponse:
    """Write every file in the batch, commit once, then report what failed."""
    # Inside the try from the first line: opening the repo is where a
    # misconfigured deployment fails -- no ICECHUNK_BUCKET, no permission on it,
    # a store that cannot be created -- and an exception raised before the first
    # structured line leaves nothing behind but the runtime's plain-text
    # traceback, which is invisible to anything filtering these logs by level.
    try:
        sqs_event = SQSEvent(event)
        processor = Processor()
        repo = processor.initialize_repo()
        records = list(sqs_event.records)
    except Exception:
        logger.exception("Could not open the store; the batch returns to the queue")
        raise

    failed: set[str] = set()
    files: list[tuple[str, str]] = []
    for record in records:
        try:
            file_key = notification_key(record.body)
        except Exception:
            logger.exception(
                "Unreadable message; it will be returned to the queue",
                extra={"message_id": record.message_id},
            )
            failed.add(record.message_id)
            continue
        if file_key is not None:
            files.append((record.message_id, file_key))

    session, write_failures = write_batch(processor, repo, files)
    failed |= write_failures
    # In record order, so the report reads the way the batch arrived.
    failures: list[PartialItemFailures] = [
        {"itemIdentifier": record.message_id}
        for record in records
        if record.message_id in failed
    ]

    if not session.has_uncommitted_changes:
        # Nothing reached the store. There is no commit to make, and Icechunk
        # would refuse an empty one anyway, so raise rather than report failures
        # piecemeal -- every message in the batch has to come back.
        if failures:
            # Each failure already logged its own cause above; this line records
            # the batch-level outcome in the same structured stream, so the
            # reason the invocation died is not left to Lambda's plain-text
            # unhandled-exception output.
            logger.error(
                "No file in this batch could be written; returning the whole batch",
                extra={"failed": len(failures), "records": len(records)},
            )
            raise RuntimeError(
                f"no file in this batch could be written "
                f"({len(failures)} of {len(records)} failed); returning the batch"
            )
        logger.info("Batch carried no writable files; nothing to commit")
        return {"batchItemFailures": []}

    try:
        snapshot_id = processor.commit_processed_files(session=session)
    except Exception:
        # Raised, not reported: without the commit even the files that wrote
        # cleanly are not stored, so the whole batch must be redelivered.
        logger.exception(
            "Commit failed; nothing was stored and every message returns to the queue"
        )
        raise

    logger.info(
        "Committed batch",
        extra={
            "snapshot_id": snapshot_id,
            "written": len(records) - len(failures),
            "failed": len(failures),
        },
    )
    # Only reachable once the commit has succeeded, which is what makes it safe
    # to let the records that are not listed here be deleted.
    return {"batchItemFailures": failures}
