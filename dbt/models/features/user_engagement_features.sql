SELECT
    user_hash,
    toDate(event_time) AS feature_date,
    uniq(stream_id) AS streams_watched,
    countIf(event_type = 'chat_message_sent') AS chat_messages,
    countIf(event_type = 'donation_sent') AS donations,
    countIf(event_type = 'subscription_started') AS subscriptions,
    round(sum(amount_eur), 2) AS amount_spent_eur,
    countIf(event_type = 'buffering_started') AS buffering_events,
    countIf(event_type = 'video_quality_changed') AS quality_changes
FROM {{ ref('stg_active_events') }}
GROUP BY user_hash, feature_date
