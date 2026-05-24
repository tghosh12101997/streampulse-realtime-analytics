from fastapi import APIRouter

from services.backend_api.app.db.clickhouse import query_json

router = APIRouter()


@router.get("/creators/{creator_id}/analytics")
def creator_analytics(creator_id: str):
    sql = f"""
    SELECT
        creator_id,
        uniq(stream_id) AS streams,
        uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
        countIf(event_type = 'chat_message_sent') AS chat_messages,
        round(sum(amount_eur), 2) AS revenue_eur,
        countIf(event_type = 'subscription_started') AS subscriptions,
        countIf(event_type = 'donation_sent') AS donations,
        round(avgIf(message_length, event_type = 'chat_message_sent'), 2) AS avg_message_length,
        quantile(0.95)(processing_lag_ms) AS p95_processing_lag_ms
    FROM raw_events
    WHERE creator_id = '{creator_id}'
      AND user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
    GROUP BY creator_id
    """
    rows = query_json(sql)
    return rows[0] if rows else {"creator_id": creator_id, "message": "No data found"}


@router.get("/streams/{stream_id}/summary")
def stream_summary(stream_id: str):
    sql = f"""
    SELECT
        stream_id,
        any(creator_id) AS creator_id,
        any(category) AS category,
        uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
        countIf(event_type = 'chat_message_sent') AS chat_messages,
        round(sum(amount_eur), 2) AS revenue_eur,
        min(event_time) AS first_event_time,
        max(event_time) AS last_event_time,
        round(avg(processing_lag_ms), 2) AS avg_processing_lag_ms
    FROM raw_events
    WHERE stream_id = '{stream_id}'
      AND user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
    GROUP BY stream_id
    """
    rows = query_json(sql)
    return rows[0] if rows else {"stream_id": stream_id, "message": "No data found"}
