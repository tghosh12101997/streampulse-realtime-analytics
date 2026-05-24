# Data model

## raw_events

`raw_events` is the central append-only analytics event table.

The table is partitioned by event date and ordered by event time, creator, stream, and event type.

## gdpr_deletion_requests

Stores pseudonymized deletion requests.

## deadletter_events

Stores invalid event payloads and validation errors.

## dbt models

- `stg_events`: raw event projection
- `stg_active_events`: excludes deleted users
- `mart_creator_analytics`: creator-level daily metrics
- `mart_investor_metrics`: platform-level investor metrics
- `mart_realtime_stream_metrics`: stream-level metrics
- `creator_daily_features`: ML-ready creator features
- `user_engagement_features`: ML-ready user engagement features
