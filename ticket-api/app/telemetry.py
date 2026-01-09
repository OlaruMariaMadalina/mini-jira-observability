from opentelemetry import trace
from opentelemetry.propagate import set_global_textmap
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.config import settings

def configure_tracing() -> TracerProvider:
  
    #Service metadata
    resource = Resource(attributes={
        "service.name": settings.SERVICE_NAME,
        "service.namespace": settings.SERVICE_NAMESPACE,
    })
    
    #Creates traces
    provider = TracerProvider(resource=resource)
    
    #Transforms the spans in OTLP and sends them to the endpoint
    exporter = OTLPSpanExporter(
        endpoint=settings.OTEL_EXPORTER_OTLP_ENDPOINT
    )

    #Collects spans in memory and sends them as a batch - to make it more efficient
    provider.add_span_processor(BatchSpanProcessor(exporter))

    #Sets the global tracer provider
    trace.set_tracer_provider(provider)

    #Setting global rule for trace propagation
    set_global_textmap(TraceContextTextMapPropagator())

    return provider
