from __future__ import annotations

import os
import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

TABLES = [
    "raw_events",
    "gdpr_deletion_requests",
    "deadletter_events",
    "stg_events",
    "stg_active_events",
    "mart_creator_analytics",
    "mart_investor_metrics",
    "mart_realtime_stream_metrics",
    "creator_daily_features",
    "user_engagement_features",
]

client = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "streampulse"),
    password=os.getenv("CLICKHOUSE_PASSWORD", "streampulse"),
    database=os.getenv("CLICKHOUSE_DATABASE", "streampulse"),
)

existing = {row[0] for row in client.query("SHOW TABLES").result_rows}
for table in TABLES:
    if table in existing:
        client.command(f"TRUNCATE TABLE {table}")
        print(f"Truncated {table}")

print("Demo data reset complete. Now run producer, consumer, and dbt again.")
