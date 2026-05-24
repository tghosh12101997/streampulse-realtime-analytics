from fastapi import APIRouter

from services.backend_api.app.db.clickhouse import query_json

router = APIRouter()


@router.get("/features/creator/{creator_id}")
def creator_features(creator_id: str):
    sql = f"""
    SELECT
        creator_id,
        toDate(event_time) AS feature_date,
        uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
        countIf(event_type = 'chat_message_sent') AS chat_messages,
        round(sum(amount_eur), 2) AS revenue_eur,
        countIf(event_type = 'subscription_started') AS subscriptions,
        round(chat_messages / nullIf(unique_viewers, 0), 4) AS chat_per_viewer,
        round(revenue_eur / nullIf(unique_viewers, 0), 4) AS revenue_per_viewer,
        round((chat_per_viewer * 0.4) + (revenue_per_viewer * 0.6), 4) AS engagement_score
    FROM raw_events
    WHERE creator_id = '{creator_id}'
      AND user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
    GROUP BY creator_id, feature_date
    ORDER BY feature_date DESC
    LIMIT 14
    """
    return {"items": query_json(sql)}
