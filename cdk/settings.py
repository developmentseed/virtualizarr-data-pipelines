import os
from typing import Any, Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings

print("STAGE from env:", os.getenv("STAGE"))


def include_trailing_slash(value: Any) -> Any:
    """Make sure the value includes a trailing slash if str"""
    if isinstance(value, str):
        return value.rstrip("/") + "/"
    return value


class StackSettings(BaseSettings):
    PROJECT_NAME: str = "virtualizarr-data-pipelines"
    STACK_NAME: str = "virtualizarr-data-pipelines"
    STAGE: Literal["dev", "prod"]
    # Optional: when blank, app.py falls back to CDK_DEFAULT_ACCOUNT (the account
    # of the active AWS credentials) so synth/deploy still resolve an environment.
    ACCOUNT_ID: str | None = None
    ACCOUNT_REGION: str = "us-east-1"
    ICECHUNK_BUCKET_NAME: str = "icechunk-outuput"
    ICECHUNK_BUCKET: str | None = None
    # Key prefix for this dataset's repo. Icechunk >=2.1.0 refuses to CREATE a
    # repo at an empty prefix (bucket root), so this must be non-empty to bootstrap
    # a new store. Passed into the Lambda env as ICECHUNK_PREFIX.
    ICECHUNK_PREFIX: str | None = None
    # Region of the Icechunk bucket, passed into the Lambda env as
    # ICECHUNK_REGION. Only needed when the bucket is not in the region the
    # stack is deployed into: left unset, no ICECHUNK_REGION reaches the
    # handlers and icechunk resolves the region from the running Lambda.
    ICECHUNK_REGION: str | None = None
    DATA_BUCKET_NAME: str | None = None
    PROJECT: str = "virtualizarr-data-pipelines"
    SNS_TOPIC: str | None = None
    # Email subscribed to the stack's alarm topic (DLQ messages). Without it
    # the alarms still fire and the topic is still created, for any other
    # subscriber; the address must confirm the subscription email from AWS.
    ALARM_EMAIL: str | None = None
    MAX_CONCURRENCY: int = 50
    SQS_BATCH_SIZE: int = 10
    # How long the consumer waits to fill a batch. Every invocation commits
    # once, so without a window a burst of arrivals becomes a commit per one
    # or two messages. Costs up to this much ingest latency. Lambda allows 0-300.
    SQS_MAX_BATCHING_WINDOW_SECONDS: int = Field(default=300, ge=0, le=300)

    # ARN of the Secrets Manager secret holding Earthdata {username, password}.
    # Optional: required only for reading protected GES DISC granules. When unset,
    # no secret resource or IAM grant is created.
    EARTHDATA_SECRET_ARN: str | None = None

    # Frequency in days to run garbage collection (requires VPC_ID).
    GARBAGE_COLLECTION_FREQUENCY: int | None = None
    # Snapshots older than this many days are expired by a GC run. This is
    # also the rollback window: a store can only be reset to a snapshot
    # younger than this.
    GC_EXPIRY_DAYS: int = 5

    VPC_ID: str | None = None
    # AWS Batch cluster reference to SSM parameter describing the AMI _or_ the AMI ID
    # If using SSM to resolve the AMI ID, prefix with `resolve:ssm`.
    # MCP_AMI_ID: str = "resolve:ssm:/mcp/amis/aml2023-ecs"
    AMI_ID: str = (
        "resolve:ssm:/aws/service/ecs/optimized-ami/amazon-linux-2/recommended/image_id"
    )

    # Cluster scaling max
    BATCH_MAX_VCPU: int = 10

    # Backfill (partitioned fork/merge) pipeline
    BACKFILL_ENABLED: bool = False
    # Bucket for backfill artifacts: the inventory, the partition manifests and
    # the pickled forks. Separate from the Icechunk bucket because
    # StepFunctions' S3JsonItemReader takes no region and assumes the stack's
    # own, so it cannot read manifests out of a bucket in another region. A
    # bucket this stack creates is always in-region; adopt an existing one with
    # BACKFILL_BUCKET only if you know it is local to the deployment.
    # S3 bucket names are globally unique, so BACKFILL_BUCKET_NAME has to be
    # changed from its default for a fresh deploy to succeed.
    BACKFILL_BUCKET_NAME: str = "backfill-artifacts"
    BACKFILL_BUCKET: str | None = None
    BACKFILL_PARTITION_SIZE: int = 500
    BACKFILL_MAX_ITEMS_PER_BATCH: int = 10
    BACKFILL_MAX_CONCURRENCY: int = 50

    # Forward SQS consumer. `None` resolves in the validator below:
    #   backfill enabled  -> default disabled (bootstrap via backfill, enable later)
    #   backfill disabled -> default enabled  (normal forward-only deployment)
    FORWARD_QUEUE_ENABLED: bool | None = None

    # Set to true when the store already exists, for example after a backfill
    # has promoted and BACKFILL_ENABLED is turned off. The stack then does not
    # deploy the initialize Lambda, so nothing initializes a populated store.
    STORE_EXISTS: bool = False

    @model_validator(mode="after")
    def _resolve_forward_queue_enabled(self) -> "StackSettings":
        if self.FORWARD_QUEUE_ENABLED is None:
            self.FORWARD_QUEUE_ENABLED = not self.BACKFILL_ENABLED
        if self.STORE_EXISTS and self.BACKFILL_ENABLED:
            raise ValueError("STORE_EXISTS conflicts with BACKFILL_ENABLED")
        if self.STORE_EXISTS and not self.FORWARD_QUEUE_ENABLED:
            raise ValueError("STORE_EXISTS requires FORWARD_QUEUE_ENABLED")
        return self
