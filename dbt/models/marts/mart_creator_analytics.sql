SELECT
    creator_id,
    toDate(event_time) AS metric_date,
    any(category) AS category,
    uniq(stream_id) AS active_streams,
    uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
    countIf(event_type = 'chat_message_sent') AS chat_messages,
    countIf(event_type = 'subscription_started') AS subscriptions,
    countIf(event_type = 'donation_sent') AS donations,
    round(sum(amount_eur), 2) AS revenue_eur,
    round(chat_messages / nullIf(unique_viewers, 0), 4) AS chat_messages_per_viewer,
    round(revenue_eur / nullIf(unique_viewers, 0), 4) AS revenue_per_viewer,
    quantile(0.95)(processing_lag_ms) AS p95_processing_lag_ms
FROM {{ ref('stg_active_events') }}
GROUP BY creator_id, metric_date
