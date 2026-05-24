SELECT
    toDate(event_time) AS metric_date,
    uniq(user_hash) AS daily_active_users,
    uniqIf(user_hash, event_type IN ('subscription_started', 'donation_sent')) AS paid_users,
    round(sum(amount_eur), 2) AS revenue_eur,
    round(revenue_eur / nullIf(daily_active_users, 0), 4) AS arpu,
    round(paid_users / nullIf(daily_active_users, 0), 4) AS paid_conversion_rate,
    uniq(creator_id) AS active_creators,
    uniq(stream_id) AS active_streams,
    countIf(event_type = 'chat_message_sent') AS chat_messages,
    countIf(event_type = 'viewer_joined') AS viewer_joins
FROM {{ ref('stg_active_events') }}
GROUP BY metric_date
