"""Runtime configuration, read from environment variables."""

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    redis_url: str = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    postgres_dsn: str = os.environ.get(
        "POSTGRES_DSN", "postgresql://gateway:gateway@localhost:5432/gateway"
    )
    upstream_url: str = os.environ.get("UPSTREAM_URL", "http://localhost:9000")
    admin_token: str = os.environ.get("ADMIN_TOKEN", "dev-admin-token")
    grpc_port: int = _int("GRPC_PORT", 50051)  # 0 disables gRPC

    # Concurrency gate (per worker process): how many requests may be in flight
    # to the model fleet, and how many may wait in the priority queue.
    gate_limit: int = _int("GATE_LIMIT", 512)
    gate_max_queue: int = _int("GATE_MAX_QUEUE", 2000)
    gate_timeout_s: float = _float("GATE_TIMEOUT_S", 5.0)

    upstream_timeout_s: float = _float("UPSTREAM_TIMEOUT_S", 30.0)

    # Request-log pipeline.
    stream_name: str = os.environ.get("EVENT_STREAM", "requests")
    stream_maxlen: int = _int("EVENT_STREAM_MAXLEN", 2_000_000)

    otel_endpoint: str = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    service_name: str = os.environ.get("OTEL_SERVICE_NAME", "inference-gateway")


settings = Settings()
