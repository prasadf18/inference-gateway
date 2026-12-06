CREATE TABLE IF NOT EXISTS gateway.request_logs
(
    ts            DateTime64(3),
    request_id    UUID,
    tenant_id     UInt32,
    plan          LowCardinality(String),
    model         LowCardinality(String),
    version       LowCardinality(String),
    protocol      LowCardinality(String),
    status        UInt16,
    latency_ms    Float32,
    queue_ms      Float32,
    upstream_ms   Float32,
    ttft_ms       Float32,
    input_units   UInt32,
    output_units  UInt32,
    error         LowCardinality(String),
    canary        UInt8,
    fallback      UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, model, ts)
TTL toDateTime(ts) + INTERVAL 90 DAY;

-- Hourly rollup maintained on every insert, for dashboards that must stay fast
-- as the raw table grows.
CREATE TABLE IF NOT EXISTS gateway.request_stats_hourly
(
    hour      DateTime,
    tenant_id UInt32,
    model     LowCardinality(String),
    version   LowCardinality(String),
    requests  AggregateFunction(count),
    errors    AggregateFunction(sum, UInt64),
    latency_q AggregateFunction(quantiles(0.5, 0.95, 0.99), Float32)
)
ENGINE = AggregatingMergeTree
ORDER BY (hour, model, version, tenant_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS gateway.request_stats_hourly_mv
TO gateway.request_stats_hourly AS
SELECT
    toStartOfHour(toDateTime(ts)) AS hour,
    tenant_id,
    model,
    version,
    countState()                                   AS requests,
    sumState(toUInt64(status >= 500))              AS errors,
    quantilesState(0.5, 0.95, 0.99)(latency_ms)    AS latency_q
FROM gateway.request_logs
GROUP BY hour, tenant_id, model, version;
