# Replace only the Live Ops Center realtime metrics SQL in dashboard/app.py with this query.
# Keep your existing Streamlit layout and cards.

live_metrics = query_df(
    """
    WITH
        if(
            isNaN(avgIf(
                if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL),
                ingest_time >= now() - INTERVAL 5 MINUTE
            )),
            0,
            round(avgIf(
                if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL),
                ingest_time >= now() - INTERVAL 5 MINUTE
            ), 2)
        ) AS avg_lag_clean,
        if(
            isNaN(quantileIf(0.95)(
                if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL),
                ingest_time >= now() - INTERVAL 5 MINUTE
            )),
            0,
            round(quantileIf(0.95)(
                if(processing_lag_ms >= 0 AND processing_lag_ms <= 5000, processing_lag_ms, NULL),
                ingest_time >= now() - INTERVAL 5 MINUTE
            ), 2)
        ) AS p95_lag_clean
    SELECT
        countIf(ingest_time >= now() - INTERVAL 5 MINUTE) AS events_last_5m,
        round(countIf(ingest_time >= now() - INTERVAL 1 MINUTE) / 60, 2) AS events_per_second_1m,
        uniqIf(user_hash, user_hash != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_viewers_estimate,
        uniqIf(stream_id, stream_id != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_streams_estimate,
        uniqIf(creator_id, creator_id != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_creators_estimate,
        countIf(event_type = 'chat_message_sent' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS chat_messages_5m,
        countIf(event_type = 'subscription_started' AND toDate(ingest_time) = today()) AS subscriptions_today,
        countIf(event_type = 'donation_sent' AND toDate(ingest_time) = today()) AS donations_today,
        avg_lag_clean AS avg_processing_lag_ms,
        p95_lag_clean AS p95_processing_lag_ms,
        dateDiff('second', max(ingest_time), now()) AS pipeline_freshness_sec,
        round(sumIf(amount_eur, toDate(ingest_time) = today()), 2) AS revenue_today_eur
    FROM raw_events
    """
)
