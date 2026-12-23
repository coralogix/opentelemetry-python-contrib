"""
This module provides functionality for creating OpenTelemetry spans for SQS events.
"""

from opentelemetry.context.context import Context
from opentelemetry.instrumentation.aws_lambda._sqs import (
    _get_sqs_span_links,
    _is_sqs_event,
)
from opentelemetry.instrumentation.aws_lambda.coralogix import (
    attributes as cx_attributes,
)
from opentelemetry.instrumentation.aws_lambda.coralogix.span import CoralogixSpan
from opentelemetry.instrumentation.aws_lambda.utils import limit_string_size
from opentelemetry.semconv.trace import SpanAttributes
from opentelemetry.trace import Span, SpanKind, set_span_in_context


class SQSSpan(CoralogixSpan):
    """
    Span for SQS events.
    """

    def is_applicable(self) -> bool:
        return _is_sqs_event(self.lambda_event)

    def before_run(self) -> tuple[Span, Context]:
        records = self.lambda_event["Records"]
        queue_url = records[0].get("eventSourceARN") or ""
        links = _get_sqs_span_links(records)

        # Get span name
        span_name = self.orig_handler_name

        # Create the span
        self.generated_span = self.tracer.start_span(
            span_name,
            context=self.parent_context,
            kind=SpanKind.CONSUMER,
            links=links
        )
        self.generated_span.set_attribute(SpanAttributes.FAAS_TRIGGER, "pubsub")
        self.generated_span.set_attribute(cx_attributes.FAAS_TRIGGER_TYPE, "SQS")
        self.generated_span.set_attribute(SpanAttributes.MESSAGING_SYSTEM, "aws.sqs")
        self.generated_span.set_attribute(SpanAttributes.MESSAGING_URL, queue_url)

        body = records[0].get("body")
        if isinstance(body, str):
            body = limit_string_size(body)
            self.generated_span.set_attribute(cx_attributes.MESSAGING_MESSAGE, body)
            self.set_rpc_request_body(body)

        dest = SQSSpan.get_queue_url(queue_url)
        if dest:
            self.generated_span.set_attribute(SpanAttributes.MESSAGING_DESTINATION, dest)

        return self.generated_span, set_span_in_context(self.generated_span)
