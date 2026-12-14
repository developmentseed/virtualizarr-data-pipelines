import aws_cdk as cdk
from aws_cdk.assertions import Match, Template
from settings import StackSettings
from stack import VirtualizarrSqsStack


def _template(**overrides: object) -> Template:
    settings = StackSettings(
        STAGE="dev",
        ACCOUNT_ID="111111111111",
        ICECHUNK_BUCKET_NAME="ice-test",
        DATA_BUCKET_NAME="data-test",
        GARBAGE_COLLECTION_FREQUENCY=2,
        VPC_ID="vpc-0123456789abcdef0",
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


def _gc_job_env(days: str) -> dict:
    return {
        "ContainerProperties": {
            "Environment": Match.array_with([{"Name": "GC_EXPIRY_DAYS", "Value": days}])
        }
    }


def test_gc_job_gets_default_expiry() -> None:
    _template().has_resource_properties("AWS::Batch::JobDefinition", _gc_job_env("5"))


def test_gc_job_gets_configured_expiry() -> None:
    _template(GC_EXPIRY_DAYS=7).has_resource_properties(
        "AWS::Batch::JobDefinition", _gc_job_env("7")
    )


def test_gc_compute_environment_uses_default_x86_instances() -> None:
    """Batch's deprecated "optimal" type means C4/M4/R4; the default x86
    classes track current families. x86 because the GC image is amd64."""
    _template().has_resource_properties(
        "AWS::Batch::ComputeEnvironment",
        {"ComputeResources": Match.object_like({"InstanceTypes": ["default_x86_64"]})},
    )
