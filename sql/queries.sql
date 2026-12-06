-- name: p50/p95/p99 latency per model (all 10M rows)
SELECT model,
       count()                              AS requests,
       round(quantile(0.50)(latency_ms), 1) AS p50_ms,
       round(quantile(0.95)(latency_ms), 1) AS p95_ms,
       round(quantile(0.99)(latency_ms), 1) AS p99_ms
FROM gateway.request_logs
WHERE status = 200
GROUP BY model
ORDER BY requests DESC;

-- name: Top 10 tenants by usage with error and rate-limit rates
SELECT tenant_id,
       any(plan)                                     AS plan,
       count()                                       AS requests,
       sum(input_units + output_units)               AS units,
       round(100 * countIf(status = 429) / count(), 2) AS rate_limited_pct,
       round(100 * countIf(status >= 500) / count(), 2) AS error_pct
FROM gateway.request_logs
GROUP BY tenant_id
ORDER BY requests DESC
LIMIT 10;

-- name: Hourly request volume and p99 for the last 24h of data
SELECT toStartOfHour(ts) AS hour,
       count()                              AS requests,
       round(quantile(0.99)(latency_ms), 1) AS p99_ms
FROM gateway.request_logs
WHERE ts >= (SELECT max(ts) FROM gateway.request_logs) - INTERVAL 24 HOUR
GROUP BY hour
ORDER BY hour;

-- name: Canary check: v1 vs v2 latency and error rate per model
SELECT model, version,
       count()                                           AS requests,
       round(quantile(0.5)(upstream_ms), 1)              AS p50_upstream_ms,
       round(quantile(0.99)(upstream_ms), 1)             AS p99_upstream_ms,
       round(100 * countIf(status >= 500) / count(), 2)  AS error_pct,
       sum(fallback)                                     AS canary_fallbacks
FROM gateway.request_logs
WHERE status != 429
GROUP BY model, version
ORDER BY model, version;

-- name: Protocol mix and median time-to-first-token for LLM
SELECT protocol,
       count()                                  AS requests,
       round(quantileIf(0.5)(ttft_ms, ttft_ms > 0), 1) AS median_ttft_ms
FROM gateway.request_logs
WHERE model = 'llm'
GROUP BY protocol
ORDER BY requests DESC;

-- name: Same hourly stats via the pre-aggregated rollup (compare speed vs raw table)
SELECT hour, model,
       countMerge(requests)                          AS requests,
       round(quantilesMerge(0.5, 0.95, 0.99)(latency_q)[3], 1) AS p99_ms
FROM gateway.request_stats_hourly
GROUP BY hour, model
ORDER BY hour DESC, model
LIMIT 24;
