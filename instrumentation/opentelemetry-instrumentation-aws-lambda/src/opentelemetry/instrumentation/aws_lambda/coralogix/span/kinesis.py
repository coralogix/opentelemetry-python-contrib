"""
This module provides functionality for creating OpenTelemetry spans for Kinesis events.
"""

import base64
import json
from typing import Any

from opentelemetry.context.context import Context
from opentelemetry.instrumentation.aws_lambda.coralogix import attributes as cx_attributes
from opentelemetry.instrumentation.aws_lambda.coralogix.logger import cx_exception
from opentelemetry.instrumentation.aws_lambda.coralogix.span import CoralogixSpan
from opentelemetry.propagate import get_global_textmap
from opentelemetry.semconv.trace import SpanAttributes
from opentelemetry.trace import Link, Span, SpanKind, set_span_in_context
from opentelemetry.trace.propagation import get_current_span


class KinesisSpan(CoralogixSpan):
    """
    Span for Kinesis events.
    """

    def is_applicable(self) -> bool:
        records = self.lambda_event.get("Records")
        if not records:
            return False

        if not records[0].get("eventSource"):
            return False

        return records[0].get("eventSource") == "aws:kinesis"

    def get_child_span_type(self) -> SpanKind:
        return SpanKind.INTERNAL

    def before_run(self) -> tuple[Span, Context]:
        links: list[Link] = []
        queue_url = ""
        first_body = None

        for index, record in enumerate(self.lambda_event.get("Records", [])):
            kinesis = record.get("kinesis") if isinstance(record, dict) else None
            if not isinstance(kinesis, dict):
                continue

            if not queue_url:
                queue_url = record.get("eventSourceARN") or ""

            data = kinesis.get("data")
            if not isinstance(data, (str, bytes)):
                continue
            try:
                decoded = base64.b64decode(data, validate=True).decode("utf-8")
                body = json.loads(decoded)
            except ValueError:
                continue
            if not isinstance(body, dict):
                continue
            if index == 0:
                first_body = body

            carrier = body.get("_context")
            if not isinstance(carrier, dict) or not carrier or not all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in carrier.items()
            ):
                continue

            try:
                context = get_global_textmap().extract(
                    carrier=carrier, context=Context()
                )
                span_context = get_current_span(context).get_span_context()
            except Exception as error:
                cx_exception(error, "Error extracting context from Kinesis record")
                continue
            if span_context.is_valid:
                links.append(Link(span_context))

        # Get span name
        span_name = self.orig_handler_name

        # Create the span
        self.generated_span = self.tracer.start_span(
            span_name,
            context=self.parent_context,
            kind=SpanKind.CONSUMER,
            links=links
        )
        self.generated_span.set_attribute(
            SpanAttributes.FAAS_TRIGGER, "pubsub"
        )
        self.generated_span.set_attribute(
            cx_attributes.FAAS_TRIGGER_TYPE, "Kinesis"
        )
        self.generated_span.set_attribute(
            SpanAttributes.MESSAGING_SYSTEM, "aws.kinesis"
        )
        self.generated_span.set_attribute(
            SpanAttributes.MESSAGING_URL, queue_url
        )

        dest = KinesisSpan.get_queue_url(queue_url)
        if dest:
            self.generated_span.set_attribute(SpanAttributes.MESSAGING_DESTINATION, dest)

        if first_body is not None:
            self.set_rpc_request_body(first_body)

        return self.generated_span, set_span_in_context(self.generated_span)

    def after_run(self, result: dict[str, Any]) -> None:
        if result.get("ResponseMetadata") and result.get("ResponseMetadata").get("HTTPStatusCode"):  # type: ignore[unknown-get]
            self.generated_span.set_attribute(
                SpanAttributes.HTTP_STATUS_CODE,
                result.get("ResponseMetadata").get("HTTPStatusCode")  # type: ignore[unknown-get]
            )
