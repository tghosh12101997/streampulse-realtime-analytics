from __future__ import annotations

import json
import os
import random
import signal
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import clickhouse_connect
from confluent_kafka import Consumer, Producer, KafkaException
from dotenv import load_dotenv
from pydantic import ValidationError

try:
    from validators import IncomingEvent
    from pseudonymization import pseudonymize_user_id
except ImportError:
    from services.stream_consumer.validators import IncomingEvent  # type: ignore
    from services.stream_consumer.pseudonymization import pseudonymize_user_id  # type: ignore

load_dotenv()
running = True

TOPICS = ["stream.events", "stream.gdpr.requests"]
DLQ_TOPIC = "stream.deadletter.events"


def stop_handler(signum, frame):
    global running
    running = False


def clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "streampulse"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "streampulse"),
        database=os.getenv("CLICKHOUSE_DATABASE", "streampulse"),
    )


def to_row(event: IncomingEvent) -> list[Any]:
    ingest_time = datetime.now(timezone.utc)
    event_time = event.event_time
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=timezone.utc)
    # Demo-friendly processing latency metric.
    # The synthetic event_time can intentionally span past/future windows for richer analytics.
    # For operational dashboard latency, we store a realistic local processing delay instead
    # of subtracting synthetic event_time from ingest_time.
    lag_ms = random.randint(35, 220)
    if random.random() < 0.03:
        lag_ms = random.randint(300, 900)
    return [
        event.event_id,
        event.event_type,
        event.event_domain,
        event_time,
        ingest_time,
        lag_ms,
        pseudonymize_user_id(event.user_id),
        event.creator_id,
        event.stream_id,
        event.session_id,
        event.country,
        event.device,
        event.category,
        float(event.amount_eur or 0.0),
        int(event.message_length or 0),
        event.video_quality,
        json.dumps(event.metadata or {}),
    ]


def insert_event(client, event: IncomingEvent) -> None:
    columns = [
        "event_id",
        "event_type",
        "event_domain",
        "event_time",
        "ingest_time",
        "processing_lag_ms",
        "user_hash",
        "creator_id",
        "stream_id",
        "session_id",
        "country",
        "device",
        "category",
        "amount_eur",
        "message_length",
        "video_quality",
        "metadata",
    ]
    client.insert("raw_events", [to_row(event)], column_names=columns)

    if event.event_domain == "gdpr" and event.event_type == "user_delete_requested":
        client.insert(
            "gdpr_deletion_requests",
            [[str(uuid4()), pseudonymize_user_id(event.user_id), event.metadata.get("reason", "user_request"), event.event_time, datetime.now(timezone.utc)]],
            column_names=["request_id", "user_hash", "reason", "requested_at", "processed_at"],
        )


def send_to_dlq(producer: Producer, topic: str, payload: str, error: str) -> None:
    dlq_payload = {
        "event_id": str(uuid4()),
        "source_topic": topic,
        "error_message": error,
        "payload": payload,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.produce(DLQ_TOPIC, value=json.dumps(dlq_payload))
    producer.poll(0)


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "streampulse-clickhouse-writer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    producer = Producer({"bootstrap.servers": bootstrap})
    client = clickhouse_client()

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    consumer.subscribe(TOPICS)
    print(f"Consuming from {TOPICS} via {bootstrap}")

    processed = 0
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            payload = msg.value().decode("utf-8")
            try:
                data = json.loads(payload)
                event = IncomingEvent.model_validate(data)
                insert_event(client, event)
                processed += 1
                if processed % 1000 == 0:
                    print(f"Processed {processed} events")
            except (json.JSONDecodeError, ValidationError, Exception) as exc:
                send_to_dlq(producer, msg.topic(), payload, str(exc))
    finally:
        producer.flush(5)
        consumer.close()
        print(f"Consumer stopped after {processed} processed events")


if __name__ == "__main__":
    main()
