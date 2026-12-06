-- Generates 10,000,000 synthetic historical request-log rows spread over the last
-- 30 days. Runs entirely inside ClickHouse, so it takes seconds, not hours.
--
-- NOTE: each rand(N) has a distinct argument on purpose. ClickHouse folds identical
-- rand() calls into one column, which would make every "random" value equal.
--
-- Shapes chosen to look like real traffic: skewed tenant volume (a few heavy
-- tenants), log-normal latencies, ~3% rate-limited, ~1.7% upstream failures,
-- 5% of traffic on a v2 canary that is ~15% faster.
INSERT INTO gateway.request_logs
SELECT
    now64(3) - toIntervalMillisecond(toUInt64(r_ts * 2592000000)) AS ts,
    generateUUIDv4()                                              AS request_id,
    tenant_id,
    plan,
    model,
    version,
    protocol,
    status,
    toFloat32(round(multiIf(status = 429, 1 + r_q * 2,
                            status = 504, 30000 + queue_ms,
                            queue_ms + upstream_ms + 2), 2))      AS latency_ms,
    toFloat32(round(if(status = 429, 0, queue_ms), 2))            AS queue_ms,
    toFloat32(round(upstream_ms, 2))                              AS upstream_ms,
    toFloat32(round(if(model = 'llm' AND status = 200, upstream_ms * 0.18, 0), 2)) AS ttft_ms,
    input_units,
    toUInt32(if(status = 200, output_units, 0))                   AS output_units,
    multiIf(status = 429, 'rate_limited', status = 502, 'upstream_error',
            status = 504, 'upstream_timeout', '')                 AS error,
    toUInt8(version = 'v2')                                       AS canary,
    toUInt8(version = 'v2' AND status = 200 AND r_fb < 0.01)      AS fallback
FROM
(
    SELECT
        r_ts, r_q, r_fb, tenant_id, model, version, protocol, status,
        multiIf(tenant_id % 10 = 0, 'enterprise', tenant_id % 3 = 0, 'pro', 'free') AS plan,
        -- queueing is worse on the free tier, which has the lowest priority
        r_q * r_q * if(tenant_id % 10 = 0, 8., if(tenant_id % 3 = 0, 25., 120.)) AS queue_ms,
        multiIf(status = 429, 0.,
                status = 504, 30000.,
                multiIf(model = 'llm', 900., model = 'asr', 320., 210.)
                  * exp(0.45 * (r_a + r_b + r_c + r_d - 2) * 1.732)   -- ~log-normal
                  * if(version = 'v2', 0.85, 1.0))                    AS upstream_ms,
        multiIf(model = 'llm', toUInt32(20 + floor(r_in * 500)),
                model = 'asr', toUInt32(1000 + floor(r_in * 30000)),
                toUInt32(20 + floor(r_in * 400)))                     AS input_units,
        multiIf(model = 'llm', toUInt32(5 + floor(r_in * r_in * 400)),
                model = 'asr', toUInt32(5 + floor(r_in * 75)),
                toUInt32(1000 + floor(r_in * 20000)))                 AS output_units
    FROM
    (
        SELECT
            r_ts, r_q, r_fb, r_in, r_a, r_b, r_c, r_d,
            toUInt32(1 + floor(pow(r_tenant, 2.5) * 999))             AS tenant_id,
            multiIf(r_model < 0.55, 'llm', r_model < 0.80, 'asr', 'tts') AS model,
            if(r_ver < 0.05, 'v2', 'v1')                              AS version,
            multiIf(r_proto < 0.80, 'http', r_proto < 0.92, 'grpc', 'websocket') AS protocol,
            multiIf(r_status < 0.030, toUInt16(429), r_status < 0.042, toUInt16(502),
                    r_status < 0.045, toUInt16(504), toUInt16(200)) AS status
        FROM
        (
            SELECT
                rand(1) / 4294967295. AS r_ts,     rand(2) / 4294967295. AS r_tenant,
                rand(3) / 4294967295. AS r_model,  rand(4) / 4294967295. AS r_ver,
                rand(5) / 4294967295. AS r_proto,  rand(6) / 4294967295. AS r_status,
                rand(7) / 4294967295. AS r_q,      rand(8) / 4294967295. AS r_fb,
                rand(9) / 4294967295. AS r_in,
                rand(10) / 4294967295. AS r_a,      rand(11) / 4294967295. AS r_b,
                rand(12) / 4294967295. AS r_c,      rand(13) / 4294967295. AS r_d
            FROM numbers(10000000)
        )
    )
)
