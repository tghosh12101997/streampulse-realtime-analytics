from __future__ import annotations

import os
from datetime import datetime

import clickhouse_connect
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(page_title="StreamPulse Command Center", page_icon="📡", layout="wide")

# -----------------------------
# Styling: Grafana / PowerBI feel
# -----------------------------
st.markdown(
    """
    <style>
    .main { background-color: #0b0f17; }
    [data-testid="stSidebar"] { background-color: #111827; }
    .block-container { padding-top: 1.4rem; padding-bottom: 2rem; }
    h1, h2, h3 { color: #f9fafb; letter-spacing: -0.03em; }
    .stCaption, p, label, span { color: #d1d5db; }
    div[data-testid="stMetric"] {
        background: linear-gradient(180deg, #111827 0%, #0f172a 100%);
        border: 1px solid #1f2937;
        border-radius: 16px;
        padding: 16px 16px 12px 16px;
        box-shadow: 0 8px 24px rgba(0,0,0,0.22);
    }
    div[data-testid="stMetricLabel"] { color: #9ca3af; font-size: 0.85rem; }
    div[data-testid="stMetricValue"] { color: #f9fafb; font-weight: 800; }
    div[data-testid="stDataFrame"] {
        border: 1px solid #1f2937;
        border-radius: 14px;
        overflow: hidden;
    }
    .status-ok {
        display: inline-block;
        padding: 0.25rem 0.65rem;
        border-radius: 999px;
        color: #bbf7d0;
        background: rgba(22, 163, 74, 0.16);
        border: 1px solid rgba(34, 197, 94, 0.35);
        font-size: 0.8rem;
        margin-right: 0.4rem;
    }
    .status-warn {
        display: inline-block;
        padding: 0.25rem 0.65rem;
        border-radius: 999px;
        color: #fde68a;
        background: rgba(245, 158, 11, 0.16);
        border: 1px solid rgba(245, 158, 11, 0.35);
        font-size: 0.8rem;
        margin-right: 0.4rem;
    }
    .section-note {
        background: #0f172a;
        border: 1px solid #1f2937;
        border-radius: 14px;
        padding: 0.75rem 1rem;
        color: #cbd5e1;
        margin-bottom: 1rem;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_resource
def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "streampulse"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "streampulse"),
        database=os.getenv("CLICKHOUSE_DATABASE", "streampulse"),
    )


def query_df(sql: str) -> pd.DataFrame:
    return get_client().query_df(sql)


def scalar(sql: str, default=0):
    df = query_df(sql)
    if df.empty:
        return default
    return df.iloc[0, 0]


def safe_int(value) -> int:
    try:
        if pd.isna(value):
            return 0
        return int(value)
    except Exception:
        return 0


def safe_float(value, digits: int = 2) -> float:
    try:
        if pd.isna(value):
            return 0.0
        return round(float(value), digits)
    except Exception:
        return 0.0


def plotly_layout(fig):
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#e5e7eb"),
        margin=dict(l=16, r=16, t=48, b=16),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    fig.update_xaxes(gridcolor="#1f2937")
    fig.update_yaxes(gridcolor="#1f2937")
    return fig


def status_badges():
    try:
        last_ingest = scalar("SELECT max(ingest_time) FROM raw_events", None)
        total_events = scalar("SELECT count() FROM raw_events", 0)
        dlq = scalar("SELECT count() FROM deadletter_events", 0)
        freshness = query_df("SELECT dateDiff('second', max(ingest_time), now()) AS freshness_seconds FROM raw_events")
        freshness_seconds = safe_int(freshness.iloc[0]["freshness_seconds"]) if not freshness.empty else 9999
        clickhouse_status = "OK"
    except Exception:
        last_ingest = None
        total_events = 0
        dlq = 0
        freshness_seconds = 9999
        clickhouse_status = "DOWN"

    live_class = "status-ok" if freshness_seconds < 60 else "status-warn"
    db_class = "status-ok" if clickhouse_status == "OK" else "status-warn"
    st.markdown(
        f"""
        <span class='{db_class}'>ClickHouse: {clickhouse_status}</span>
        <span class='{live_class}'>Pipeline freshness: {freshness_seconds}s</span>
        <span class='status-ok'>Raw events: {int(total_events):,}</span>
        <span class='status-ok'>DLQ: {int(dlq):,}</span>
        <span class='status-ok'>Last ingest: {last_ingest}</span>
        """,
        unsafe_allow_html=True,
    )


st.title("📡 StreamPulse Command Center")
st.caption("Real-time analytics backend for live-streaming events: Kafka-compatible events, ClickHouse, dbt, GDPR workflows, and feature tables.")
status_badges()
st.divider()

page = st.sidebar.radio(
    "View",
    [
        "Live Ops Center",
        "Creator Intelligence",
        "Investor Board",
        "Stream Quality",
        "Audience Analytics",
        "GDPR & Governance",
        "Feature Store",
        "Pipeline Health",
    ],
)

# -----------------------------
# 1. Live Ops Center
# -----------------------------
if page == "Live Ops Center":
    st.subheader("Live Ops Center")
    st.markdown("<div class='section-note'>Live operational metrics are calculated using <b>ingest_time</b>, which reflects when events actually reached ClickHouse.</div>", unsafe_allow_html=True)

    metrics = query_df(
        """
        SELECT
            countIf(ingest_time >= now() - INTERVAL 5 MINUTE) AS events_last_5m,
            round(countIf(ingest_time >= now() - INTERVAL 1 MINUTE) / 60, 2) AS events_per_second_1m,
            uniqIf(user_hash, user_hash != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_viewers_estimate,
            uniqIf(stream_id, stream_id != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_streams_estimate,
            uniqIf(creator_id, creator_id != '' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS active_creators_estimate,
            countIf(event_type = 'chat_message_sent' AND ingest_time >= now() - INTERVAL 5 MINUTE) AS chat_messages_5m,
            countIf(event_type = 'subscription_started' AND ingest_time >= today()) AS subscriptions_today,
            countIf(event_type = 'donation_sent' AND ingest_time >= today()) AS donations_today,
            dateDiff('second', max(ingest_time), now()) AS pipeline_freshness_sec,
            if(
                isNaN(avgIf(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000 AND ingest_time >= now() - INTERVAL 5 MINUTE)),
                0,
                round(avgIf(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000 AND ingest_time >= now() - INTERVAL 5 MINUTE), 2)
            ) AS avg_valid_lag_ms,
            if(
                isNaN(quantileIf(0.95)(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000 AND ingest_time >= now() - INTERVAL 5 MINUTE)),
                0,
                round(quantileIf(0.95)(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000 AND ingest_time >= now() - INTERVAL 5 MINUTE), 2)
            ) AS p95_valid_lag_ms,
            round(sumIf(amount_eur, toDate(ingest_time) = today()), 2) AS revenue_today_eur
        FROM raw_events
        """
    )
    row = metrics.iloc[0].to_dict() if not metrics.empty else {}

    cols = st.columns(6)
    cols[0].metric("Events last 5m", f"{safe_int(row.get('events_last_5m')):,}")
    cols[1].metric("Events/sec", safe_float(row.get("events_per_second_1m")))
    cols[2].metric("Active viewers", f"{safe_int(row.get('active_viewers_estimate')):,}")
    cols[3].metric("Active streams", f"{safe_int(row.get('active_streams_estimate')):,}")
    cols[4].metric("Active creators", f"{safe_int(row.get('active_creators_estimate')):,}")
    cols[5].metric("Revenue today €", f"{safe_float(row.get('revenue_today_eur')):,.2f}")

    cols = st.columns(6)
    cols[0].metric("Chat messages 5m", f"{safe_int(row.get('chat_messages_5m')):,}")
    cols[1].metric("Subscriptions today", f"{safe_int(row.get('subscriptions_today')):,}")
    cols[2].metric("Donations today", f"{safe_int(row.get('donations_today')):,}")
    cols[3].metric("Pipeline freshness sec", safe_int(row.get("pipeline_freshness_sec")))
    cols[4].metric("Avg valid lag ms", safe_float(row.get("avg_valid_lag_ms")))
    cols[5].metric("p95 valid lag ms", safe_float(row.get("p95_valid_lag_ms")))

    timeline = query_df(
        """
        SELECT
            toStartOfMinute(ingest_time) AS minute,
            count() AS events,
            if(
                isNaN(avgIf(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000)),
                0,
                round(avgIf(processing_lag_ms, processing_lag_ms BETWEEN 0 AND 5000), 2)
            ) AS avg_valid_lag_ms,
            round(sum(amount_eur), 2) AS revenue_eur
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 60 MINUTE
        GROUP BY minute
        ORDER BY minute
        """
    )

    col_a, col_b = st.columns(2)
    if not timeline.empty:
        with col_a:
            st.plotly_chart(plotly_layout(px.line(timeline, x="minute", y="events", title="Events per minute")), use_container_width=True)
        with col_b:
            st.plotly_chart(plotly_layout(px.line(timeline, x="minute", y="avg_valid_lag_ms", title="Valid processing lag over time")), use_container_width=True)

    col_a, col_b = st.columns(2)
    event_mix = query_df(
        """
        SELECT event_type, count() AS events
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 15 MINUTE
        GROUP BY event_type
        ORDER BY events DESC
        """
    )
    top_streams = query_df(
        """
        SELECT
            stream_id,
            any(creator_id) AS creator_id,
            any(category) AS category,
            count() AS events,
            uniq(user_hash) AS unique_users,
            round(sum(amount_eur), 2) AS revenue_eur
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 15 MINUTE
        GROUP BY stream_id
        ORDER BY events DESC
        LIMIT 15
        """
    )
    with col_a:
        if not event_mix.empty:
            st.plotly_chart(plotly_layout(px.bar(event_mix, x="event_type", y="events", title="Event type distribution, last 15 min")), use_container_width=True)
    with col_b:
        st.markdown("#### Top active streams")
        st.dataframe(top_streams, use_container_width=True, hide_index=True)

# -----------------------------
# 2. Creator Intelligence
# -----------------------------
elif page == "Creator Intelligence":
    st.subheader("Creator Intelligence")
    st.markdown("<div class='section-note'>Creator-level analytics aggregate pseudonymized user activity, chat intensity, subscriptions, donations, and revenue.</div>", unsafe_allow_html=True)

    top_creators = query_df(
        """
        SELECT
            creator_id,
            any(category) AS category,
            uniq(user_hash) AS unique_viewers,
            countIf(event_type = 'chat_message_sent') AS chat_messages,
            countIf(event_type = 'subscription_started') AS subscriptions,
            countIf(event_type = 'donation_sent') AS donations,
            round(sum(amount_eur), 2) AS revenue_eur,
            round(chat_messages / nullIf(unique_viewers, 0), 4) AS chat_per_viewer,
            round(revenue_eur / nullIf(unique_viewers, 0), 4) AS revenue_per_viewer,
            round((chat_per_viewer * 0.4) + (revenue_per_viewer * 0.6), 4) AS engagement_score
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 24 HOUR
          AND user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
        GROUP BY creator_id
        ORDER BY revenue_eur DESC, unique_viewers DESC
        LIMIT 50
        """
    )

    st.dataframe(top_creators.head(20), use_container_width=True, hide_index=True)
    col_a, col_b = st.columns(2)
    if not top_creators.empty:
        with col_a:
            st.plotly_chart(plotly_layout(px.bar(top_creators.head(15), x="creator_id", y="revenue_eur", title="Top creators by revenue")), use_container_width=True)
        with col_b:
            st.plotly_chart(plotly_layout(px.bar(top_creators.head(15), x="creator_id", y="engagement_score", title="Top creators by engagement score")), use_container_width=True)

    if not top_creators.empty:
        creator = st.selectbox("Inspect creator", top_creators["creator_id"].tolist())
        creator_trend = query_df(
            f"""
            SELECT
                toStartOfMinute(ingest_time) AS minute,
                count() AS events,
                uniq(user_hash) AS viewers,
                countIf(event_type = 'chat_message_sent') AS chats,
                round(sum(amount_eur), 2) AS revenue
            FROM raw_events
            WHERE creator_id = '{creator}'
              AND ingest_time >= now() - INTERVAL 60 MINUTE
            GROUP BY minute
            ORDER BY minute
            """
        )
        if not creator_trend.empty:
            st.plotly_chart(plotly_layout(px.line(creator_trend, x="minute", y=["viewers", "chats", "revenue"], title=f"Creator detail trend: {creator}")), use_container_width=True)

# -----------------------------
# 3. Investor Board
# -----------------------------
elif page == "Investor Board":
    st.subheader("Investor Board")
    investor = query_df(
        """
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
        ORDER BY metric_date
        """
    )

    if not investor.empty:
        latest = investor.iloc[-1].to_dict()
        cols = st.columns(6)
        cols[0].metric("DAU", f"{safe_int(latest.get('daily_active_users')):,}")
        cols[1].metric("Paid users", f"{safe_int(latest.get('paid_users')):,}")
        cols[2].metric("Revenue €", f"{safe_float(latest.get('revenue_eur')):,.2f}")
        cols[3].metric("ARPU €", safe_float(latest.get("arpu"), 4))
        cols[4].metric("ARPPU €", safe_float(latest.get("arppu"), 4))
        cols[5].metric("Paid conversion", f"{safe_float(latest.get('paid_conversion_rate') * 100 if latest.get('paid_conversion_rate') is not None else 0)}%")

    st.dataframe(investor, use_container_width=True, hide_index=True)
    if not investor.empty:
        col_a, col_b = st.columns(2)
        with col_a:
            st.plotly_chart(plotly_layout(px.line(investor, x="metric_date", y="revenue_eur", title="Revenue over time")), use_container_width=True)
        with col_b:
            st.plotly_chart(plotly_layout(px.line(investor, x="metric_date", y="daily_active_users", title="Daily active users")), use_container_width=True)

# -----------------------------
# 4. Stream Quality
# -----------------------------
elif page == "Stream Quality":
    st.subheader("Stream Quality Monitoring")
    st.markdown("<div class='section-note'>Quality monitoring is estimated from buffering, buffering-ended, and video quality change events.</div>", unsafe_allow_html=True)

    quality = query_df(
        """
        SELECT
            countIf(event_type = 'buffering_started' AND ingest_time >= now() - INTERVAL 30 MINUTE) AS buffering_events_30m,
            countIf(event_type = 'buffering_ended' AND ingest_time >= now() - INTERVAL 30 MINUTE) AS buffering_ended_30m,
            countIf(event_type = 'video_quality_changed' AND ingest_time >= now() - INTERVAL 30 MINUTE) AS quality_switches_30m,
            countIf(event_type = 'viewer_joined' AND ingest_time >= now() - INTERVAL 30 MINUTE) AS viewer_joins_30m,
            round(buffering_events_30m / nullIf(viewer_joins_30m, 0) * 1000, 2) AS buffering_per_1000_joins
        FROM raw_events
        """
    )
    q = quality.iloc[0].to_dict() if not quality.empty else {}
    cols = st.columns(5)
    cols[0].metric("Buffering 30m", f"{safe_int(q.get('buffering_events_30m')):,}")
    cols[1].metric("Buffer end 30m", f"{safe_int(q.get('buffering_ended_30m')):,}")
    cols[2].metric("Quality switches", f"{safe_int(q.get('quality_switches_30m')):,}")
    cols[3].metric("Viewer joins", f"{safe_int(q.get('viewer_joins_30m')):,}")
    cols[4].metric("Buffering / 1k joins", safe_float(q.get("buffering_per_1000_joins")))

    col_a, col_b = st.columns(2)
    problem_streams = query_df(
        """
        SELECT
            stream_id,
            any(creator_id) AS creator_id,
            any(category) AS category,
            countIf(event_type = 'buffering_started') AS buffering_events,
            countIf(event_type = 'video_quality_changed') AS quality_switches,
            uniq(user_hash) AS affected_users
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 60 MINUTE
        GROUP BY stream_id
        ORDER BY buffering_events DESC, quality_switches DESC
        LIMIT 20
        """
    )
    quality_timeline = query_df(
        """
        SELECT
            toStartOfMinute(ingest_time) AS minute,
            countIf(event_type = 'buffering_started') AS buffering_started,
            countIf(event_type = 'buffering_ended') AS buffering_ended,
            countIf(event_type = 'video_quality_changed') AS quality_changed
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 60 MINUTE
        GROUP BY minute
        ORDER BY minute
        """
    )
    with col_a:
        st.markdown("#### Streams with most quality issues")
        st.dataframe(problem_streams, use_container_width=True, hide_index=True)
    with col_b:
        if not quality_timeline.empty:
            st.plotly_chart(plotly_layout(px.line(quality_timeline, x="minute", y=["buffering_started", "quality_changed"], title="Quality issues over time")), use_container_width=True)

# -----------------------------
# 5. Audience Analytics
# -----------------------------
elif page == "Audience Analytics":
    st.subheader("Audience Analytics")

    col_a, col_b = st.columns(2)
    by_country = query_df(
        """
        SELECT country, uniq(user_hash) AS users, count() AS events, round(sum(amount_eur), 2) AS revenue_eur
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 24 HOUR
        GROUP BY country
        ORDER BY users DESC
        LIMIT 20
        """
    )
    by_device = query_df(
        """
        SELECT device, uniq(user_hash) AS users, count() AS events, round(sum(amount_eur), 2) AS revenue_eur
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 24 HOUR
        GROUP BY device
        ORDER BY users DESC
        """
    )
    with col_a:
        if not by_country.empty:
            st.plotly_chart(plotly_layout(px.bar(by_country, x="country", y="users", title="Audience by country")), use_container_width=True)
    with col_b:
        if not by_device.empty:
            st.plotly_chart(plotly_layout(px.pie(by_device, names="device", values="users", title="Audience by device")), use_container_width=True)

    by_category = query_df(
        """
        SELECT category, uniq(user_hash) AS users, count() AS events, round(sum(amount_eur), 2) AS revenue_eur
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 24 HOUR
        GROUP BY category
        ORDER BY revenue_eur DESC
        LIMIT 15
        """
    )
    if not by_category.empty:
        st.plotly_chart(plotly_layout(px.bar(by_category, x="category", y=["users", "revenue_eur"], barmode="group", title="Category performance")), use_container_width=True)
    st.dataframe(by_country, use_container_width=True, hide_index=True)

# -----------------------------
# 6. GDPR & Governance
# -----------------------------
elif page == "GDPR & Governance":
    st.subheader("GDPR & Data Governance")
    st.markdown("<div class='section-note'>User IDs are pseudonymized before analytics storage. GDPR deletion requests are stored as events and downstream analytics exclude deleted user hashes.</div>", unsafe_allow_html=True)

    gdpr = query_df(
        """
        SELECT
            toDate(requested_at) AS request_date,
            count() AS deletion_requests,
            uniq(user_hash) AS unique_users
        FROM gdpr_deletion_requests
        GROUP BY request_date
        ORDER BY request_date DESC
        """
    )
    overview = query_df(
        """
        SELECT
            (SELECT uniq(user_hash) FROM raw_events) AS pseudonymized_users,
            (SELECT uniq(user_hash) FROM gdpr_deletion_requests) AS deleted_users,
            (SELECT count() FROM gdpr_deletion_requests) AS deletion_requests,
            (SELECT count() FROM deadletter_events) AS dlq_events,
            (SELECT count() FROM raw_events) AS raw_events
        """
    )
    o = overview.iloc[0].to_dict() if not overview.empty else {}
    cols = st.columns(5)
    cols[0].metric("Pseudonymized users", f"{safe_int(o.get('pseudonymized_users')):,}")
    cols[1].metric("Deleted users", f"{safe_int(o.get('deleted_users')):,}")
    cols[2].metric("Deletion requests", f"{safe_int(o.get('deletion_requests')):,}")
    cols[3].metric("DLQ events", f"{safe_int(o.get('dlq_events')):,}")
    cols[4].metric("Raw events", f"{safe_int(o.get('raw_events')):,}")

    st.markdown("#### Deletion request audit")
    st.dataframe(gdpr, use_container_width=True, hide_index=True)

# -----------------------------
# 7. Feature Store
# -----------------------------
elif page == "Feature Store":
    st.subheader("ML Feature Store: Creator Engagement Features")
    features = query_df(
        """
        SELECT
            creator_id,
            toDate(ingest_time) AS feature_date,
            uniqIf(user_hash, event_type = 'viewer_joined') AS unique_viewers,
            countIf(event_type = 'chat_message_sent') AS chat_messages,
            round(sum(amount_eur), 2) AS revenue_eur,
            countIf(event_type = 'subscription_started') AS subscriptions,
            round(chat_messages / nullIf(unique_viewers, 0), 4) AS chat_per_viewer,
            round(revenue_eur / nullIf(unique_viewers, 0), 4) AS revenue_per_viewer,
            round((chat_per_viewer * 0.4) + (revenue_per_viewer * 0.6), 4) AS engagement_score
        FROM raw_events
        WHERE ingest_time >= now() - INTERVAL 7 DAY
          AND user_hash NOT IN (SELECT user_hash FROM gdpr_deletion_requests)
        GROUP BY creator_id, feature_date
        ORDER BY engagement_score DESC
        LIMIT 100
        """
    )
    st.dataframe(features.head(30), use_container_width=True, hide_index=True)
    if not features.empty:
        st.plotly_chart(plotly_layout(px.bar(features.head(20), x="creator_id", y="engagement_score", title="Top creator engagement scores")), use_container_width=True)

# -----------------------------
# 8. Pipeline Health
# -----------------------------
else:
    st.subheader("Pipeline Health")
    health = query_df(
        """
        SELECT
            (SELECT count() FROM raw_events) AS raw_events,
            (SELECT count() FROM deadletter_events) AS dlq_events,
            (SELECT count() FROM gdpr_deletion_requests) AS gdpr_requests,
            (SELECT count() FROM mart_creator_analytics) AS creator_mart_rows,
            (SELECT count() FROM mart_investor_metrics) AS investor_mart_rows,
            (SELECT count() FROM creator_daily_features) AS creator_feature_rows,
            (SELECT max(ingest_time) FROM raw_events) AS last_ingest_time,
            (SELECT dateDiff('second', max(ingest_time), now()) FROM raw_events) AS freshness_seconds
        """
    )
    h = health.iloc[0].to_dict() if not health.empty else {}
    cols = st.columns(4)
    cols[0].metric("Raw events", f"{safe_int(h.get('raw_events')):,}")
    cols[1].metric("DLQ events", f"{safe_int(h.get('dlq_events')):,}")
    cols[2].metric("GDPR requests", f"{safe_int(h.get('gdpr_requests')):,}")
    cols[3].metric("Freshness sec", safe_int(h.get("freshness_seconds")))
    cols = st.columns(3)
    cols[0].metric("Creator mart rows", f"{safe_int(h.get('creator_mart_rows')):,}")
    cols[1].metric("Investor mart rows", f"{safe_int(h.get('investor_mart_rows')):,}")
    cols[2].metric("Feature rows", f"{safe_int(h.get('creator_feature_rows')):,}")

    table_counts = query_df(
        """
        SELECT name AS table_name, total_rows, total_bytes
        FROM system.tables
        WHERE database = 'streampulse'
        ORDER BY total_rows DESC
        """
    )
    st.markdown("#### ClickHouse table inventory")
    st.dataframe(table_counts, use_container_width=True, hide_index=True)
