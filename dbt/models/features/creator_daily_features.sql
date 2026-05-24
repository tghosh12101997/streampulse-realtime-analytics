SELECT
    creator_id,
    toDate(event_time) AS feature_date,
    uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
    countIf(event_type = 'chat_message_sent') AS chat_messages,
    countIf(event_type = 'subscription_started') AS subscriptions,
    countIf(event_type = 'donation_sent') AS donations,
    round(sum(amount_eur), 2) AS revenue_eur,
    round(chat_messages / nullIf(unique_viewers, 0), 4) AS chat_per_viewer,
    round(revenue_eur / nullIf(unique_viewers, 0), 4) AS revenue_per_viewer,
    round((chat_per_viewer * 0.4) + (revenue_per_viewer * 0.6), 4) AS engagement_score
FROM {{ ref('stg_active_events') }}
GROUP BY creator_id, feature_date
