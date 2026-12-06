"""Prometheus metrics.

With several uvicorn workers each process has its own counters, so we use
prometheus_client's multiprocess mode (PROMETHEUS_MULTIPROC_DIR) and aggregate
at scrape time.
"""

import os

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
)

_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)

REQUESTS = Counter(
    "gateway_requests_total",
    "Requests handled by the gateway",
    ["model", "protocol", "status", "plan"],
)
LATENCY = Histogram(
    "gateway_request_duration_seconds",
    "End-to-end latency seen by the client",
    ["model", "protocol"],
    buckets=_BUCKETS,
)
UPSTREAM_LATENCY = Histogram(
    "gateway_upstream_duration_seconds",
    "Time spent waiting for the model fleet",
    ["model", "version"],
    buckets=_BUCKETS,
)
QUEUE_WAIT = Histogram(
    "gateway_queue_wait_seconds",
    "Time spent in the priority queue before reaching the model fleet",
    ["plan"],
    buckets=(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5),
)
INFLIGHT = Gauge(
    "gateway_inflight_requests",
    "Requests currently holding a concurrency slot",
    multiprocess_mode="livesum",
)
RATE_LIMITED = Counter("gateway_rate_limited_total", "Requests rejected by rate limit", ["plan"])
CANARY_FALLBACK = Counter(
    "gateway_canary_fallback_total",
    "Canary calls that failed and were retried on the stable version",
    ["model"],
)
EVENTS_DROPPED = Counter(
    "gateway_events_dropped_total", "Request-log events dropped because the buffer was full"
)


def render() -> tuple[bytes, str]:
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        return generate_latest(registry), CONTENT_TYPE_LATEST
    return generate_latest(), CONTENT_TYPE_LATEST
