"""Every Lambda logs to a log group the stack owns. Lambda's implicit
/aws/lambda/<fn> groups keep logs forever and survive `cdk destroy`."""

from typing import Any

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template
from settings import StackSettings
from stack import VirtualizarrSqsStack


def _template(**overrides: object) -> Template:
    settings = StackSettings(
        STAGE="dev",
        ACCOUNT_ID="111111111111",
        ICECHUNK_BUCKET_NAME="ice-test",
        DATA_BUCKET_NAME="data-test",
        **overrides,  # type: ignore[arg-type]
    )
    app = cdk.App()
    stack = VirtualizarrSqsStack(
        app,
        settings.STACK_NAME,
        settings=settings,
        env={"account": settings.ACCOUNT_ID, "region": settings.ACCOUNT_REGION},
    )
    return Template.from_stack(stack)


@pytest.mark.parametrize(
    "overrides",
    [{}, {"BACKFILL_ENABLED": True, "BACKFILL_BUCKET_NAME": "bf-test"}],
    ids=["forward", "backfill"],
)
def test_every_function_logs_to_a_stack_owned_group_with_retention(
    overrides: dict[str, Any],
) -> None:
    template = _template(**overrides)
    groups = template.find_resources("AWS::Logs::LogGroup")
    functions = template.find_resources("AWS::Lambda::Function")
    assert functions

    for name, function in functions.items():
        config = function["Properties"].get("LoggingConfig", {})
        assert "LogGroup" in config, f"{name} logs to an implicit log group"
        group = groups[config["LogGroup"]["Ref"]]
        assert group["Properties"]["RetentionInDays"] == 30, name
        assert group["DeletionPolicy"] == "Delete", name
