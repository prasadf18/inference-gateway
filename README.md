# Inference Gateway

A production-style API gateway for serving ML models (ASR, LLM, TTS) over **HTTP, WebSocket and gRPC**: authentication, distributed rate limiting, priority scheduling, canary rollouts, an event-driven request-log pipeline into **ClickHouse**, and full observability.

The model servers are **mocks** (they sleep for realistic log-normal latencies and stream tokens; there is no ML and no GPU). That is deliberate: the engineering problem is the gateway in front of the models, and a mock fleet lets you load-test it on a laptop and inject failures on demand.

```
                       ┌──────────────────────── gateway (FastAPI, N workers) ────────────────────────┐
 client ── HTTP ──────▶│ auth ─▶ rate limit ─▶ priority gate ─▶ canary router ─▶ upstream client      │──▶ mock model fleet
        ── WebSocket ─▶│ (PG+Redis  (Redis Lua    (enterprise >   (Redis config,   (httpx pool,        │    asr / llm / tts
        ── gRPC ──────▶│  cache)    token bucket)  pro > free)     % split,         streaming,          │    v1 + v2
                       │                                           auto-fallback)  timeouts)          │
                       └───────┬───────────────────────────────────────────────────────────────────────┘
                               │ non-blocking batched XADD
                               ▼
                        Redis Stream ──▶ log-consumer (consumer group, ack after insert) ──▶ ClickHouse
                                                                                              │  request_logs (10M+ rows)
 Prometheus ◀── /metrics (multiprocess)                                                       │  hourly rollup (MV)
 Grafana    ◀── Prometheus                                                                    ▼
 Jaeger     ◀── OpenTelemetry traces                                                     analytics SQL
```

## What it demonstrates

| Capability | Where |
|---|---|
| FastAPI service with HTTP, **WebSocket** token streaming and **gRPC** (unary + server streaming) sharing one pipeline | `gateway/main.py`, `gateway/grpc_server.py`, `gateway/service.py` |
| API-key auth, keys stored as SHA-256 hashes, Redis-cached lookups incl. negative caching | `gateway/security.py` |
| **Distributed token-bucket rate limiter**, atomic in a Redis Lua script, per-tenant, per-plan | `gateway/ratelimit.py` |
| **Priority scheduling**: bounded concurrency gate where enterprise overtakes queued free-tier requests; load shedding when the queue is full | `gateway/priority.py` |
| **Canary rollouts**: % traffic split per model, changed at runtime via admin API; failed canary calls transparently fall back to stable | `gateway/routing.py`, `gateway/service.py` |
| **Event-driven logging**: non-blocking buffer → Redis Streams → consumer group → batched ClickHouse inserts, at-least-once | `gateway/events.py`, `workers/log_consumer.py` |
| **ClickHouse** schema with partitioning, TTL and an `AggregatingMergeTree` hourly rollup via materialized view | `sql/clickhouse/` |
| **PostgreSQL** for tenants and API keys | `sql/postgres/` |
| Metrics (Prometheus, multiprocess-safe), tracing (OpenTelemetry → Jaeger), Grafana dashboard | `gateway/metrics.py`, `gateway/telemetry.py`, `deploy/` |
| Docker, docker-compose, GitHub Actions CI (lint, unit tests, end-to-end smoke test of all three protocols) | `Dockerfile`, `docker-compose.yml`, `.github/workflows/ci.yml` |
| Load testing with Locust against 200 tenants | `loadtest/locustfile.py` |

## Run it

Requirements: Docker, Python 3.12+.

```bash
docker compose up -d --build --wait        # postgres, redis, clickhouse, mock models, gateway, consumer, prometheus, grafana, jaeger

pip install -r requirements-dev.txt
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. gateway/proto/inference.proto

python scripts/smoke.py                    # end-to-end checks across HTTP, WebSocket and gRPC
pytest                                     # unit tests (rate-limit tests need Redis; see below)
```

Host ports (chosen to avoid common clashes): gateway `8080`, gRPC `50051`, Grafana `3000`, Prometheus `9090`, Jaeger `16686`, Postgres `5433`, Redis `6380`, ClickHouse HTTP `8124`, mock models `9100`.
Point the Redis-backed tests at the stack with `REDIS_URL=redis://localhost:6380/0 pytest`.

### Try the API

Demo keys (local development only): `sk_free_demo`, `sk_pro_demo`, `sk_ent_demo`.

```bash
curl -s localhost:8080/v1/llm/chat -H "Authorization: Bearer sk_ent_demo" -H "content-type: application/json" \
  -d '{"messages":[{"role":"user","content":"hello"}],"max_tokens":32}' -i

curl -s localhost:8080/v1/asr -H "Authorization: Bearer sk_pro_demo" -H "content-type: application/json" -d '{"audio_seconds":5}'
```

Responses carry `X-Request-Id`, `X-Model-Version` and `X-RateLimit-Remaining`. Over the limit you get `429` with `Retry-After`; when saturated, `503`.

Interactive docs: http://localhost:8080/docs

**WebSocket** (`/v1/llm/stream`, send one chat JSON per turn, receive `{"token": ...}` frames then `{"done": true}`):
`ws://localhost:8080/v1/llm/stream?api_key=sk_ent_demo`

**gRPC**: see `gateway/proto/inference.proto`; pass the key as `x-api-key` metadata.

### Canary rollout

```bash
# send 10% of LLM traffic to v2
curl -X PUT localhost:8080/admin/routes/llm -H "x-admin-token: dev-admin-token" -H "content-type: application/json" \
  -d '{"stable":"v1","canary":"v2","canary_pct":10}'

# break v2 in the model fleet; clients still get 200s because the gateway falls back to v1
curl -X POST localhost:9100/_chaos -H "content-type: application/json" -d '{"v2_error_rate":1.0}'
```

Watch **Upstream p95 by model version** and **Canary fallbacks/sec** on the Grafana dashboard (http://localhost:3000).

## 10 million request logs in ClickHouse

```bash
python scripts/seed_history.py --reset     # generates 10,000,000 rows inside ClickHouse
python scripts/run_queries.py              # runs and times the analytics queries in sql/queries.sql
```

The generator produces skewed tenant volume, log-normal latencies, ~3% rate-limited, ~1.7% upstream failures and a 5% v2 canary slice. See `sql/queries.sql` for p50/p95/p99 per model, top tenants, hourly trends, a v1 vs v2 canary comparison and the pre-aggregated rollup.

## Load testing

```bash
SCENARIO=mixed      locust -f loadtest/locustfile.py --headless -u 400 -r 100 -t 60s --host http://localhost:8080 --csv loadtest/results/mixed
SCENARIO=enterprise locust -f loadtest/locustfile.py --headless -u 400 -r 100 -t 60s --host http://localhost:8080 --csv loadtest/results/enterprise
```

## Design notes and trade-offs

- **Rate limiting is atomic and clock-safe.** The bucket check-and-take is a single Lua script using Redis `TIME`, so every worker and replica sees one consistent bucket.
- **Logging never blocks a request.** `emit()` is an O(1) append; a background task ships pipelined batches. If Redis stalls and the buffer fills, events are dropped and counted (`gateway_events_dropped_total`) rather than failing API calls.
- **The log consumer is at-least-once.** It acks only after ClickHouse accepts the batch, so a crash re-delivers; duplicates are possible, so analytics should tolerate them.
- **The concurrency gate is per worker process.** Global fairness would need a shared queue; per-worker is simpler and removes a Redis hop from the hot path.
- **Canary fallback hides canary failures from users** but records them (`fallback` column, `gateway_canary_fallback_total`), so a bad release is visible to operators and invisible to customers. Streaming requests only fall back if the canary fails before the first token.
- **Prometheus multiprocess mode** is used because the gateway runs several uvicorn workers.

## Limitations (honest list)

- Model servers are mocks; absolute latencies say nothing about real model performance, only about the gateway's overhead and behaviour.
- Single-node docker-compose. Kubernetes manifests, an HPA and multi-cloud deployment are not included yet.
- Auth is API keys only (no OAuth/JWT), and there is no key-management API.
- gRPC runs plaintext; terminate TLS in front of it.
