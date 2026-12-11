"""Handler: fast-forward main to the backfill tip, then delete the branch.

Deleting the branch keeps Init's check meaningful: an existing `backfill`
branch always means a run in progress or a failed one, never a finished one.
It also means a retried promote whose first attempt landed finds no branch;
that is the work already done, not a failure, so it returns success.
"""

from typing import Any

from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.utilities.typing import LambdaContext
from virtualizarr_processor import backfill
from virtualizarr_processor.processor import Processor

logger = Logger()
tracer = Tracer()


@logger.inject_lambda_context()
@tracer.capture_lambda_handler
def handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    processor = Processor()
    repo = processor.open_backfill_repo()
    if "backfill" not in repo.list_branches():
        snapshot = repo.lookup_branch("main")
        logger.info(
            "No backfill branch: an earlier attempt already promoted it",
            extra={"snapshot": snapshot},
        )
        return {"promoted": True, "snapshot": snapshot}

    tip = backfill.promote(repo)
    logger.info("Promoted main to backfill tip", extra={"snapshot": tip})
    # Only if the branch is still what was promoted: a forced Init of another
    # run may already have replaced it, and that run's branch must survive.
    # The promote has landed, so a failed delete only warns: the next Init
    # will refuse until it is forced.
    try:
        if repo.lookup_branch("backfill") == tip:
            repo.delete_branch("backfill")
    except Exception:
        logger.exception("Promoted, but could not delete the backfill branch")
    return {"promoted": True, "snapshot": tip}
