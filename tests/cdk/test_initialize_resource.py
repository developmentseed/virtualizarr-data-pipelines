"""The initialize Lambda runs as a provider-backed custom resource.

CloudFormation then waits for the handler's result, so a failed init fails
the deploy, whether the stack creates the Icechunk bucket or adopts an
existing one.
"""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template
from settings import StackSettings
from stack import VirtualizarrSqsStack


def _template(**bucket: str) -> Template:
    settings = StackSettings(
        STAGE="dev",
        ACCOUNT_ID="111111111111",
        DATA_BUCKET_NAME="data-test",
        **bucket,  # type: ignore[arg-type]
    )
    app = cdk.App()
    stack = VirtualizarrSqsStack(
        app,
        settings.STACK_NAME,
        settings=settings,
        env={"account": settings.ACCOUNT_ID, "region": settings.ACCOUNT_REGION},
    )
    return Template.from_stack(stack)


BUCKET_MODES = pytest.mark.parametrize(
    "bucket",
    [{"ICECHUNK_BUCKET_NAME": "created-bucket"}, {"ICECHUNK_BUCKET": "existing"}],
    ids=["created-bucket", "existing-bucket"],
)


@BUCKET_MODES
def test_initialize_runs_as_a_provider_backed_custom_resource(
    bucket: dict[str, str],
) -> None:
    template = _template(**bucket)

    template.resource_count_is("AWS::CloudFormation::CustomResource", 1)


@BUCKET_MODES
def test_no_fire_and_forget_sdk_call_resource(bucket: dict[str, str]) -> None:
    # AwsCustomResource ("Custom::AWS") invoked the Lambda asynchronously, so
    # CloudFormation never saw the init's outcome.
    _template(**bucket).resource_count_is("Custom::AWS", 0)


@BUCKET_MODES
def test_no_policy_grants_the_nonexistent_lambda_invoke_action(
    bucket: dict[str, str],
) -> None:
    resources = _template(**bucket).to_json()["Resources"]
    actions = [
        action
        for resource in resources.values()
        if resource["Type"] == "AWS::IAM::Policy"
        for statement in resource["Properties"]["PolicyDocument"]["Statement"]
        for action in (
            statement["Action"]
            if isinstance(statement["Action"], list)
            else [statement["Action"]]
        )
    ]

    assert "lambda:Invoke" not in actions
