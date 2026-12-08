from typing import Any

from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.utilities.typing import LambdaContext
from virtualizarr_processor.processor import Processor

logger = Logger()
tracer = Tracer()


@logger.inject_lambda_context()
@tracer.capture_lambda_handler
def handler(event: Any, context: LambdaContext) -> None:
    # As a CloudFormation custom resource this also receives the Delete sent
    # on stack teardown, which must leave the store alone.
    if event.get("RequestType") == "Delete":
        logger.info("Custom resource Delete; leaving the Icechunk store in place")
        return
    # Exceptions must propagate: as a custom resource, a swallowed failure
    # reports a successful deploy with no initialized store.
    virtualizarr_processor = Processor()
    virtualizarr_processor.initialize_repo()
    logger.info("Icechunk initialized")
