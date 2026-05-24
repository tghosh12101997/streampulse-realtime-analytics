SELECT
    stream_id,
    any(creator_id) AS creator_id,
    any(category) AS category,
    uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
    countIf(event_type = 'chat_message_sent') AS chat_messages,
    countIf(event_type = 'buffering_started') AS buffering_events,
    countIf(event_type = 'video_quality_changed') AS quality_changes,
    round(sum(amount_eur), 2) AS revenue_eur,
    min(event_time) AS first_event_time,
    max(event_time) AS last_event_time,
    round(avg(processing_lag_ms), 2) AS avg_processing_lag_ms,
    quantile(0.95)(processing_lag_ms) AS p95_processing_lag_ms
FROM {{ ref('stg_active_events') }}
GROUP BY stream_id
