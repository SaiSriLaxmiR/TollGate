"""OpenTelemetry tracing."""
from __future__ import annotations
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from .config import OtelConfig
AGENT="tollgate.agent";TOOL="tollgate.tool";OUTCOME="tollgate.outcome";REQUEST_ID="tollgate.request_id";UPSTREAM="tollgate.upstream";REPLICA="tollgate.replica";BREAKER_STATE="tollgate.breaker_state";MAYBE_EXECUTED="tollgate.maybe_executed"
def provider_from_config(otel:OtelConfig)->TracerProvider|None:
    if not otel.endpoint:return None
    provider=TracerProvider(resource=Resource.create({"service.name":otel.service_name}));provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{otel.endpoint.rstrip('/')}/v1/traces")));return provider
def tracer_for(provider:TracerProvider|None)->trace.Tracer:
    return trace.NoOpTracer() if provider is None else provider.get_tracer("tollgate")
