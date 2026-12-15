from typing import Any

from aws_cdk import (
    CfnOutput,
    CustomResource,
    Duration,
    Stack,
    Tags,
)
from aws_cdk import (
    aws_cloudwatch as cloudwatch,
)
from aws_cdk import (
    aws_cloudwatch_actions as cloudwatch_actions,
)
from aws_cdk import (
    aws_ec2 as ec2,
)
from aws_cdk import (
    aws_ecr_assets as ecr_assets,
)
from aws_cdk import (
    aws_events as events,
)
from aws_cdk import (
    aws_events_targets as targets,
)
from aws_cdk import (
    aws_iam as iam,
)
from aws_cdk import (
    aws_lambda as _lambda,
)
from aws_cdk import (
    aws_lambda_event_sources as lambda_event_sources,
)
from aws_cdk import (
    aws_s3 as s3,
)
from aws_cdk import (
    aws_secretsmanager as secretsmanager,
)
from aws_cdk import (
    aws_sns as sns,
)
from aws_cdk import (
    aws_sns_subscriptions as subscriptions,
)
from aws_cdk import (
    aws_sqs as sqs,
)
from aws_cdk import custom_resources as cr
from constructs import Construct
from settings import StackSettings  # type: ignore[import-not-found]
from stack_constructs import BackfillPipeline, BatchInfra, BatchJob, function_log_group


class VirtualizarrSqsStack(Stack):
    def __init__(
        self: Any,
        scope: Construct,
        construct_id: str,
        settings: StackSettings,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        Tags.of(self).add("Project", settings.PROJECT)

        self.dlq = sqs.Queue(
            self,
            f"{settings.STACK_NAME}-Dlq",
            queue_name=f"{settings.STACK_NAME}-Dlq",
            retention_period=Duration.days(14),
        )

        consumer_timeout = Duration.minutes(5)
        self.queue = sqs.Queue(
            self,
            f"{settings.STACK_NAME}-queue",
            queue_name=f"{settings.STACK_NAME}-queue",
            # AWS guidance: 6x the consumer's timeout plus its batching window.
            visibility_timeout=Duration.seconds(
                6 * consumer_timeout.to_seconds()
                + settings.SQS_MAX_BATCHING_WINDOW_SECONDS
            ),
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=20,
                queue=self.dlq,
            ),
        )
        # A message reaches the DLQ only after max_receive_count failed
        # receives, and SQS never retries it from there: it expires after the
        # retention period and its file stays missing from the store. Nothing
        # fails loudly when that happens, so alarm on it.
        self.alarm_topic = sns.Topic(self, "AlarmTopic")
        if settings.ALARM_EMAIL:
            self.alarm_topic.add_subscription(
                subscriptions.EmailSubscription(settings.ALARM_EMAIL)
            )
        CfnOutput(
            self,
            "AlarmTopicArn",
            value=self.alarm_topic.topic_arn,
            description="SNS topic the stack's alarms notify; subscribe to it.",
        )
        dlq_alarm = cloudwatch.Alarm(
            self,
            "DlqMessagesAlarm",
            # Explicit name: alarm emails lead with it, and the generated one
            # is unreadable.
            alarm_name=f"{settings.STACK_NAME}-DlqMessagesAlarm",
            metric=self.dlq.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(5), statistic="Maximum"
            ),
            threshold=0,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            # An idle DLQ publishes no datapoints; that is the healthy state.
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            alarm_description=(
                "Messages reached the dead-letter queue after exhausting their "
                "receives, so their files are missing from the store. SQS never "
                "retries out of the DLQ and the messages expire 14 days after "
                "they were first sent. Check the consumer Lambda's logs for the "
                "cause, fix it, then redrive the DLQ to the source queue."
            ),
        )
        dlq_alarm.add_alarm_action(cloudwatch_actions.SnsAction(self.alarm_topic))

        if settings.ICECHUNK_BUCKET:
            self.icechunk_bucket = s3.Bucket.from_bucket_name(
                self,
                f"{settings.STACK_NAME}-bucket",
                bucket_name=settings.ICECHUNK_BUCKET,
            )
        else:
            self.icechunk_bucket = s3.Bucket(
                self,
                f"{settings.STACK_NAME}-bucket",
                bucket_name=settings.ICECHUNK_BUCKET_NAME,
            )

        CfnOutput(
            self,
            "IcechunkBucketName",
            value=self.icechunk_bucket.bucket_name,
            description="Icechunk store bucket.",
        )

        # Shared processor env: resolved by virtualizarr_processor at runtime to
        # open the icechunk store (ICECHUNK_BUCKET set => S3) and to read protected
        # GES DISC granules via Earthdata (EARTHDATA_SECRET_ARN).
        # Only include env keys when set so synth doesn't inject a None value,
        # and so an unset ICECHUNK_REGION leaves the region to icechunk rather
        # than pinning the bucket to the region this stack deploys into.
        self.processor_env = {
            "ICECHUNK_BUCKET": self.icechunk_bucket.bucket_name,
        }
        if settings.ICECHUNK_REGION:
            self.processor_env["ICECHUNK_REGION"] = settings.ICECHUNK_REGION
        if settings.ICECHUNK_PREFIX:
            self.processor_env["ICECHUNK_PREFIX"] = settings.ICECHUNK_PREFIX
        if settings.EARTHDATA_SECRET_ARN:
            self.processor_env["EARTHDATA_SECRET_ARN"] = settings.EARTHDATA_SECRET_ARN

        self.earthdata_secret = (
            secretsmanager.Secret.from_secret_complete_arn(
                self, "EarthdataSecret", settings.EARTHDATA_SECRET_ARN
            )
            if settings.EARTHDATA_SECRET_ARN
            else None
        )

        if settings.SNS_TOPIC:
            self.sns_topic = sns.Topic.from_topic_arn(
                self,
                f"{settings.STACK_NAME}-sns-topic",
                topic_arn=settings.SNS_TOPIC,
            )

            self.sns_topic.add_subscription(
                subscriptions.SqsSubscription(
                    self.queue,
                    raw_message_delivery=True,
                )
            )

        self.process_messages_lambda = _lambda.DockerImageFunction(
            self,
            f"{settings.STACK_NAME}-process_messages_lambda",
            log_group=function_log_group(self, "process-messages-logs"),
            code=_lambda.DockerImageCode.from_image_asset(
                directory="lambda",
                file="process_messages/Dockerfile",
                platform=ecr_assets.Platform.LINUX_AMD64,  # or LINUX_AMD64
            ),
            architecture=_lambda.Architecture.X86_64,
            timeout=consumer_timeout,
            memory_size=2048,
            environment=dict(self.processor_env),
        )

        self.queue.grant_consume_messages(self.process_messages_lambda)
        if self.earthdata_secret is not None:
            self.earthdata_secret.grant_read(self.process_messages_lambda)

        # Grant Lambda permission to read the source data files from S3.
        self.process_messages_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",
                    "s3:ListBucket",
                ],
                resources=[
                    f"arn:aws:s3:::{settings.DATA_BUCKET_NAME}/*",
                    f"arn:aws:s3:::{settings.DATA_BUCKET_NAME}",
                ],
            )
        )

        self.icechunk_bucket.grant_read_write(self.process_messages_lambda)

        # Partial batch reporting is required, and load-bearing: the handler
        # returns a failure list only after its commit has succeeded, so the
        # records it omits really are stored. Without this flag Lambda ignores
        # that list and deletes the failed messages along with the rest. A
        # failed commit is signalled by raising instead, which fails the
        # invocation and redelivers the whole batch.
        self.process_messages_lambda.add_event_source(
            lambda_event_sources.SqsEventSource(
                self.queue,
                batch_size=settings.SQS_BATCH_SIZE,
                max_batching_window=Duration.seconds(
                    settings.SQS_MAX_BATCHING_WINDOW_SECONDS
                ),
                report_batch_item_failures=True,
                max_concurrency=settings.MAX_CONCURRENCY,
                enabled=settings.FORWARD_QUEUE_ENABLED,
            )
        )

        # When backfill is enabled, initialize_backfill_store (the Step Functions
        # Init step) is the sole store bootstrap. Skipping the deploy-time seed
        # avoids a create_array("foo", ...) collision on `main`. When
        # STORE_EXISTS is set the store is already there, so it is skipped too.
        if not settings.BACKFILL_ENABLED and not settings.STORE_EXISTS:
            self.initialize_icechunk_lambda = _lambda.DockerImageFunction(
                self,
                f"{settings.STACK_NAME}-initialize-icechunk-lambda",
                log_group=function_log_group(self, "initialize-icechunk-logs"),
                code=_lambda.DockerImageCode.from_image_asset(
                    directory="lambda",
                    file="initialize/Dockerfile",
                    platform=ecr_assets.Platform.LINUX_AMD64,  # or LINUX_AMD64
                ),
                architecture=_lambda.Architecture.X86_64,
                timeout=Duration.minutes(5),
                memory_size=2048,
                environment=dict(self.processor_env),
            )

            self.icechunk_bucket.grant_read_write(self.initialize_icechunk_lambda)
            if self.earthdata_secret is not None:
                self.earthdata_secret.grant_read(self.initialize_icechunk_lambda)

            # A provider-backed custom resource, whether the bucket is created
            # here or adopted: CloudFormation waits for the handler, so a
            # failed init fails the deploy. The handler ignores Delete.
            self.custom_resource_provider = cr.Provider(
                self,
                "S3BucketCustomResourceProvider",
                on_event_handler=self.initialize_icechunk_lambda,
                log_group=function_log_group(self, "initialize-provider-logs"),
            )

            self.bucket_custom_resource = CustomResource(
                self,
                "S3BucketCustomResource",
                service_token=self.custom_resource_provider.service_token,
                properties={
                    "BucketName": self.icechunk_bucket.bucket_name,
                },
            )

            self.bucket_custom_resource.node.add_dependency(self.icechunk_bucket)

        if settings.GARBAGE_COLLECTION_FREQUENCY:
            self.vpc = ec2.Vpc.from_lookup(self, "VPC", vpc_id=settings.VPC_ID)

            self.gc_image_asset = ecr_assets.DockerImageAsset(
                self,
                "GCImage",
                directory="lambda",
                file="garbage_collect/Dockerfile",
                platform=ecr_assets.Platform.LINUX_AMD64,
            )

            self.batch_infra = BatchInfra(
                self,
                "Batch-Infra",
                max_vcpu=settings.BATCH_MAX_VCPU,
                ami_id=settings.AMI_ID,
                vpc=self.vpc,
                stage=settings.STAGE,
                stack_name=settings.STACK_NAME,
            )

            self.gc_job = BatchJob(
                self,
                "GC-Job",
                vcpu=2,
                image_asset=self.gc_image_asset,
                memory_mb=2000,
                retry_attempts=1,
                environment={
                    **self.processor_env,
                    "GC_EXPIRY_DAYS": str(settings.GC_EXPIRY_DAYS),
                },
            )
            self.icechunk_bucket.grant_read_write(self.gc_job.role)
            if self.earthdata_secret is not None:
                self.earthdata_secret.grant_read(self.gc_job.role)

            self.cron_rule = events.Rule(
                self,
                "GarbageCollectionSchedule",
                schedule=events.Schedule.rate(
                    Duration.days(settings.GARBAGE_COLLECTION_FREQUENCY)
                ),
            )

            self.cron_rule.add_target(
                targets.BatchJob(
                    job_queue_arn=self.batch_infra.queue.job_queue_arn,
                    job_queue_scope=self.batch_infra.queue,
                    job_definition_arn=self.gc_job.job_def.job_definition_arn,
                    job_definition_scope=self.gc_job.job_def,
                    job_name="garbage-collection",
                )
            )

        if settings.BACKFILL_ENABLED:
            if settings.BACKFILL_BUCKET:
                self.backfill_bucket = s3.Bucket.from_bucket_name(
                    self,
                    "BackfillArtifactsBucket",
                    bucket_name=settings.BACKFILL_BUCKET,
                )
            else:
                self.backfill_bucket = s3.Bucket(
                    self,
                    "BackfillArtifactsBucket",
                    bucket_name=settings.BACKFILL_BUCKET_NAME,
                )

            CfnOutput(
                self,
                "BackfillBucketName",
                value=self.backfill_bucket.bucket_name,
                description="Backfill artifacts bucket. Upload the backfill "
                "inventory here: it holds the partition manifests and forks, and "
                "is in the stack's region, which the Step Functions item reader "
                "requires.",
            )

            self.backfill_pipeline = BackfillPipeline(
                self,
                "BackfillPipeline",
                icechunk_bucket=self.icechunk_bucket,
                backfill_bucket=self.backfill_bucket,
                icechunk_prefix=settings.ICECHUNK_PREFIX,
                icechunk_region=settings.ICECHUNK_REGION,
                data_bucket_name=settings.DATA_BUCKET_NAME,
                partition_size=settings.BACKFILL_PARTITION_SIZE,
                max_items_per_batch=settings.BACKFILL_MAX_ITEMS_PER_BATCH,
                max_concurrency=settings.BACKFILL_MAX_CONCURRENCY,
                earthdata_secret_arn=settings.EARTHDATA_SECRET_ARN,
            )

            CfnOutput(
                self,
                "BackfillStateMachineArn",
                value=self.backfill_pipeline.state_machine.state_machine_arn,
                description="Start a backfill with: aws stepfunctions start-execution "
                '--state-machine-arn <this> --input \'{"inventory_uri": "s3://..."}\'',
            )
