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


def _logical_id(template: Template, resource_type: str, name_fragment: str) -> str:
    ids: list[str] = [
        logical_id
        for logical_id in template.find_resources(resource_type)
        if name_fragment in logical_id
    ]
    assert len(ids) == 1, ids
    return ids[0]


def test_any_message_in_the_dlq_raises_an_alarm_on_the_alarm_topic() -> None:
    """A message reaches the DLQ only after 20 failed receives, and SQS never
    retries it from there: it expires after 14 days, and its file is missing
    from the store until someone redrives it."""
    template = _template()
    dlq = _logical_id(template, "AWS::SQS::Queue", "Dlq")
    topic = _logical_id(template, "AWS::SNS::Topic", "AlarmTopic")

    template.has_resource_properties(
        "AWS::CloudWatch::Alarm",
        {
            "AlarmName": "virtualizarr-data-pipelines-DlqMessagesAlarm",
            "MetricName": "ApproximateNumberOfMessagesVisible",
            "Namespace": "AWS/SQS",
            "Dimensions": [
                {"Name": "QueueName", "Value": {"Fn::GetAtt": [dlq, "QueueName"]}}
            ],
            "Statistic": "Maximum",
            "ComparisonOperator": "GreaterThanThreshold",
            "Threshold": 0,
            "EvaluationPeriods": 1,
            "TreatMissingData": "notBreaching",
            "AlarmActions": [{"Ref": topic}],
            "AlarmDescription": Match.string_like_regexp("redrive"),
        },
    )


def test_the_alarm_topic_arn_is_an_output_for_other_subscribers() -> None:
    template = _template()
    topic = _logical_id(template, "AWS::SNS::Topic", "AlarmTopic")
    template.has_output("*", {"Value": {"Ref": topic}})


def test_alarm_email_subscribes_to_the_alarm_topic() -> None:
    template = _template(ALARM_EMAIL="ops@example.com")
    topic = _logical_id(template, "AWS::SNS::Topic", "AlarmTopic")
    template.has_resource_properties(
        "AWS::SNS::Subscription",
        {
            "Protocol": "email",
            "Endpoint": "ops@example.com",
            "TopicArn": {"Ref": topic},
        },
    )


def test_no_email_subscription_without_alarm_email() -> None:
    _template().resource_count_is("AWS::SNS::Subscription", 0)
