from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
)
from opentelemetry.trace import Span, SpanKind, Status, StatusCode, Tracer


def create_tracer_provider(
    service_name: str,
    otlp_endpoint: str = "",
    span_exporter: SpanExporter | None = None,
) -> TracerProvider:
    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    if span_exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    elif otlp_endpoint:
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint)
        provider.add_span_processor(BatchSpanProcessor(exporter))
    return provider


def start_genai_span(
    tracer: Tracer,
    request_model: str,
    primary_provider: str,
    key_prefix: str,
    stream: bool,
) -> Span:
    span = tracer.start_span(name=f"chat {request_model}", kind=SpanKind.CLIENT)
    span.set_attribute("gen_ai.operation.name", "chat")
    span.set_attribute("gen_ai.provider.name", primary_provider)
    span.set_attribute("gen_ai.request.model", request_model)
    span.set_attribute("gateway.key_prefix", key_prefix)
    span.set_attribute("gateway.stream", stream)
    return span


def finish_genai_span(
    span: Span,
    served_provider: str,
    served_model: str,
    input_tokens: int,
    output_tokens: int,
    cache_hit: bool,
    aborted_early: bool,
    attempts: int,
    ttft_ms: float | None = None,
    failover_reason: str | None = None,
    error_type: str | None = None,
) -> None:
    span.set_attribute("gen_ai.provider.name", served_provider)
    span.set_attribute("gen_ai.response.model", served_model)
    span.set_attribute("gen_ai.usage.input_tokens", input_tokens)
    span.set_attribute("gen_ai.usage.output_tokens", output_tokens)
    span.set_attribute("gateway.cache_hit", cache_hit)
    span.set_attribute("gateway.aborted_early", aborted_early)
    span.set_attribute("gateway.failover_attempt", max(0, attempts - 1))
    if ttft_ms is not None:
        span.set_attribute("gateway.ttft_ms", round(ttft_ms, 3))
    if failover_reason:
        span.set_attribute("gateway.failover_reason", failover_reason)
    if error_type:
        span.set_attribute("error.type", error_type)
        span.set_status(Status(StatusCode.ERROR, error_type))
    else:
        span.set_status(Status(StatusCode.OK))
    span.end()
