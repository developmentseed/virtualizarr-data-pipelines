import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template
from pydantic import ValidationError
from settings import StackSettings
from stack import VirtualizarrSqsStack


def _settings(**overrides: object) -> StackSettings:
    return StackSettings(
        STAGE="dev",
        ACCOUNT_ID="111111111111",
        ICECHUNK_BUCKET_NAME="ice-test",
        DATA_BUCKET_NAME="data-test",
        **overrides,  # type: ignore[arg-type]
    )


def _template(**overrides: object) -> Template:
    settings = _settings(**overrides)
    app = cdk.App()
    stack = VirtualizarrSqsStack(
        app,
        settings.STACK_NAME,
        settings=settings,
        env={"account": settings.ACCOUNT_ID, "region": settings.ACCOUNT_REGION},
    )
    return Template.from_stack(stack)


def test_consumer_waits_to_fill_a_batch_before_committing() -> None:
    """Each consumer invocation commits once, so without a window a burst of
    arrivals becomes a commit per one or two messages."""
    _template().has_resource_properties(
        "AWS::Lambda::EventSourceMapping",
        {"BatchSize": 10, "MaximumBatchingWindowInSeconds": 300},
    )


def test_batching_window_is_configurable() -> None:
    _template(SQS_MAX_BATCHING_WINDOW_SECONDS=30).has_resource_properties(
        "AWS::Lambda::EventSourceMapping", {"MaximumBatchingWindowInSeconds": 30}
    )


def test_visibility_timeout_covers_six_consumer_timeouts_plus_the_window() -> None:
    """AWS guidance: a message must stay hidden for 6x the function timeout
    plus the batching window, or it is redelivered while still in flight."""
    _template(SQS_MAX_BATCHING_WINDOW_SECONDS=30).has_resource_properties(
        "AWS::SQS::Queue",
        {"QueueName": "virtualizarr-data-pipelines-queue", "VisibilityTimeout": 1830},
    )


@pytest.mark.parametrize("seconds", [-1, 301])
def test_batching_window_outside_lambdas_limit_is_rejected(seconds: int) -> None:
    with pytest.raises(ValidationError):
        _settings(SQS_MAX_BATCHING_WINDOW_SECONDS=seconds)
