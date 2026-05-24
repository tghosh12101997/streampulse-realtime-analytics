-- Replace the Processing lag over time timeline query with this.
-- It ignores old synthetic outliers and only plots realistic local ingestion lag.
SELECT
    toStartOfMinute(ingest_time) AS minute,
    round(avg(if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL)), 2) AS avg_lag_ms,
    round(quantile(0.95)(if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL)), 2) AS p95_lag_ms
FROM raw_events
WHERE ingest_time >= now() - INTERVAL 60 MINUTE
GROUP BY minute
ORDER BY minute
