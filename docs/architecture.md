# Architecture

StreamPulse uses an event-driven architecture for live streaming analytics.

## Flow

1. Event simulator generates realistic platform events.
2. Events are published to Redpanda, a Kafka-compatible broker.
3. Stream consumer validates events, pseudonymizes user IDs, and stores clean records in ClickHouse.
4. Invalid events are routed to a dead-letter topic.
5. dbt models transform raw events into analytics marts and feature tables.
6. FastAPI exposes analytics and feature endpoints.
7. Streamlit visualizes real-time and historical metrics.

## Production mapping

In production, the event simulator would be replaced by application services such as web clients, mobile apps, video infrastructure, payment services, and creator tools.
