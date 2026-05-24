CREATE DATABASE IF NOT EXISTS streampulse;

CREATE TABLE IF NOT EXISTS streampulse.raw_events
(
    event_id String,
    event_type LowCardinality(String),
    event_domain LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC') DEFAULT now64(3),
    processing_lag_ms UInt64,
    user_hash String,
    creator_id String,
    stream_id String,
    session_id String,
    country LowCardinality(String),
    device LowCardinality(String),
    category LowCardinality(String),
    amount_eur Float64,
    message_length UInt32,
    video_quality LowCardinality(String),
    metadata String
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (event_time, creator_id, stream_id, event_type);

CREATE TABLE IF NOT EXISTS streampulse.deadletter_events
(
    event_id String,
    topic String,
    error_message String,
    payload String,
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(created_at)
ORDER BY (created_at, topic);

CREATE TABLE IF NOT EXISTS streampulse.gdpr_deletion_requests
(
    request_id String,
    user_hash String,
    reason String,
    requested_at DateTime64(3, 'UTC'),
    processed_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(requested_at)
ORDER BY (requested_at, user_hash);

CREATE TABLE IF NOT EXISTS streampulse.creator_dimension
(
    creator_id String,
    creator_name String,
    category LowCardinality(String),
    country LowCardinality(String),
    creator_tier LowCardinality(String),
    created_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY creator_id;

CREATE TABLE IF NOT EXISTS streampulse.stream_dimension
(
    stream_id String,
    creator_id String,
    category LowCardinality(String),
    scheduled_start DateTime64(3, 'UTC'),
    planned_duration_minutes UInt32
)
ENGINE = MergeTree
ORDER BY (creator_id, stream_id);
