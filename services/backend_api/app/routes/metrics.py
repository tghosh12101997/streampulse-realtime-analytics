from fastapi import APIRouter

from services.backend_api.app.db.clickhouse import query_json

router = APIRouter()


@router.get("/metrics/realtime")
def realtime_metrics():
    sql = """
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
    rows = query_json(sql)
    return rows[0] if rows else {
        "events_last_5m": 0,
        "events_per_second_1m": 0,
        "active_viewers_estimate": 0,
        "active_streams_estimate": 0,
        "active_creators_estimate": 0,
        "chat_messages_5m": 0,
        "subscriptions_today": 0,
        "donations_today": 0,
        "avg_processing_lag_ms": 0,
        "p95_processing_lag_ms": 0,
        "pipeline_freshness_sec": None,
        "revenue_today_eur": 0,
    }


@router.get("/investor-metrics/daily")
def investor_metrics_daily():
    sql = """
    SELECT
        toDate(ingest_time) AS metric_date,
        uniq(user_hash) AS daily_active_users,
        uniqIf(user_hash, event_type IN ('subscription_started', 'donation_sent')) AS paid_users,
        round(sum(amount_eur), 2) AS revenue_eur,
        round(revenue_eur / nullIf(daily_active_users, 0), 4) AS arpu,
        round(revenue_eur / nullIf(paid_users, 0), 4) AS arppu,
        round(paid_users / nullIf(daily_active_users, 0), 4) AS paid_conversion_rate,
        uniq(creator_id) AS active_creators,
        uniq(stream_id) AS active_streams,
        countIf(event_type = 'chat_message_sent') AS chat_messages
    FROM raw_events
    WHERE user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
    GROUP BY metric_date
    ORDER BY metric_date DESC
    LIMIT 30
    """
    return {"items": query_json(sql)}


@router.get("/metrics/event-distribution")
def event_distribution():
    sql = """
    SELECT event_type, count() AS events
    FROM raw_events
    WHERE ingest_time >= now() - INTERVAL 15 MINUTE
    GROUP BY event_type
    ORDER BY events DESC
    """
    return {"items": query_json(sql)}


@router.get("/metrics/pipeline-health")
def pipeline_health():
    sql = """
    SELECT
        (SELECT count() FROM raw_events) AS raw_events,
        (SELECT count() FROM deadletter_events) AS dlq_events,
        (SELECT count() FROM gdpr_deletion_requests) AS gdpr_requests,
        dateDiff('second', (SELECT max(ingest_time) FROM raw_events), now()) AS freshness_sec
    """
    rows = query_json(sql)
    return rows[0] if rows else {}
