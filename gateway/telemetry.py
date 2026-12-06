"""Optional OpenTelemetry tracing. Enabled only when an OTLP endpoint is set."""

import logging

from .config import settings

log = logging.getLogger("gateway.telemetry")


def setup(app) -> None:
    if not settings.otel_endpoint:
        return
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(resource=Resource.create({"service.name": settings.service_name}))
        provider.add_span_processor(
            BatchSpanProcessor(
                OTLPSpanExporter(endpoint=f"{settings.otel_endpoint.rstrip('/')}/v1/traces")
            )
        )
        trace.set_tracer_provider(provider)
        FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,healthz,readyz")
        log.info("OpenTelemetry tracing enabled -> %s", settings.otel_endpoint)
    except Exception:  # tracing must never take the API down
        log.exception("Failed to enable OpenTelemetry")
