from __future__ import annotations

import argparse
import json
import os
import random
import signal
import time
from datetime import datetime, timezone, timedelta
from uuid import uuid4

from confluent_kafka import Producer
from dotenv import load_dotenv
from faker import Faker

try:
    from event_schemas import StreamingEvent
except ImportError:
    from services.event_simulator.event_schemas import StreamingEvent  # type: ignore

load_dotenv()
faker = Faker()
running = True

TOPIC_EVENTS = "stream.events"
TOPIC_GDPR = "stream.gdpr.requests"

CATEGORIES = ["gaming", "music", "sports", "education", "finance", "cooking", "fitness", "talk_show", "esports", "technology"]
COUNTRIES = ["DE", "IN", "US", "GB", "FR", "NL", "ES", "IT", "BR", "JP"]
DEVICES = ["mobile", "web", "tv", "tablet"]
VIDEO_QUALITIES = ["360p", "480p", "720p", "1080p", "1440p"]
CREATOR_TIERS = ["starter", "affiliate", "partner", "premium"]

EVENT_WEIGHTS = [
    ("viewer_joined", 32),
    ("viewer_left", 20),
    ("chat_message_sent", 25),
    ("donation_sent", 4),
    ("subscription_started", 3),
    ("subscription_cancelled", 1),
    ("buffering_started", 5),
    ("buffering_ended", 4),
    ("video_quality_changed", 5),
    ("user_delete_requested", 1),
]


def weighted_event_type() -> str:
    values = [item[0] for item in EVENT_WEIGHTS]
    weights = [item[1] for item in EVENT_WEIGHTS]
    return random.choices(values, weights=weights, k=1)[0]


def event_domain(event_type: str) -> str:
    if event_type in {"viewer_joined", "viewer_left", "buffering_started", "buffering_ended", "video_quality_changed"}:
        return "viewer"
    if event_type == "chat_message_sent":
        return "chat"
    if event_type in {"donation_sent", "subscription_started", "subscription_cancelled"}:
        return "payment"
    if event_type == "user_delete_requested":
        return "gdpr"
    return "creator"


def build_creators(count: int) -> list[dict]:
    return [
        {
            "creator_id": f"creator_{i:04d}",
            "creator_name": faker.user_name(),
            "category": random.choice(CATEGORIES),
            "country": random.choice(COUNTRIES),
            "creator_tier": random.choice(CREATOR_TIERS),
        }
        for i in range(1, count + 1)
    ]


def build_streams(creators: list[dict], streams_per_creator: int) -> list[dict]:
    streams = []
    for creator in creators:
        for index in range(streams_per_creator):
            stream_id = f"stream_{creator['creator_id']}_{index:03d}"
            streams.append(
                {
                    "stream_id": stream_id,
                    "creator_id": creator["creator_id"],
                    "category": creator["category"],
                    "scheduled_start": datetime.now(timezone.utc) - timedelta(minutes=random.randint(1, 240)),
                    "planned_duration_minutes": random.choice([30, 45, 60, 90, 120, 180]),
                }
            )
    return streams


def build_event(users: list[str], streams: list[dict]) -> StreamingEvent:
    stream = random.choice(streams)
    event_type = weighted_event_type()
    user_id = random.choice(users)
    amount = 0.0
    message_length = 0
    metadata = {}

    if event_type == "donation_sent":
        amount = random.choice([1.99, 2.99, 4.99, 9.99, 19.99, 49.99])
    elif event_type == "subscription_started":
        amount = random.choice([4.99, 9.99, 14.99])
    elif event_type == "chat_message_sent":
        message_length = random.randint(3, 180)
        metadata = {"contains_emoji": random.random() < 0.35, "language": random.choice(["en", "de", "hi", "es"])}
    elif event_type == "video_quality_changed":
        metadata = {"previous_quality": random.choice(VIDEO_QUALITIES)}

    return StreamingEvent(
        event_type=event_type,
        event_domain=event_domain(event_type),
        event_time=datetime.now(timezone.utc),
        user_id=user_id,
        creator_id=stream["creator_id"],
        stream_id=stream["stream_id"],
        session_id=f"session_{uuid4().hex[:12]}",
        country=random.choice(COUNTRIES),
        device=random.choice(DEVICES),
        category=stream["category"],
        amount_eur=amount,
        message_length=message_length,
        video_quality=random.choice(VIDEO_QUALITIES),
        metadata=metadata,
    )


def delivery_report(err, msg):
    if err is not None:
        print(f"delivery failed: {err}")


def stop_handler(signum, frame):
    global running
    running = False


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate live streaming events into Kafka-compatible Redpanda.")
    parser.add_argument("--events-per-second", type=int, default=50)
    parser.add_argument("--creators", type=int, default=100)
    parser.add_argument("--users", type=int, default=50_000)
    parser.add_argument("--streams-per-creator", type=int, default=5)
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = Producer({"bootstrap.servers": bootstrap})

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    users = [f"user_{i:07d}" for i in range(1, args.users + 1)]
    creators = build_creators(args.creators)
    streams = build_streams(creators, args.streams_per_creator)

    interval = 1 / max(args.events_per_second, 1)
    count = 0
    print(f"Producing events to {bootstrap} at {args.events_per_second} events/sec")

    while running:
        event = build_event(users, streams)
        payload = event.model_dump(mode="json")
        topic = TOPIC_GDPR if event.event_domain == "gdpr" else TOPIC_EVENTS
        producer.produce(topic, key=event.creator_id, value=json.dumps(payload), callback=delivery_report)
        producer.poll(0)
        count += 1
        if count % 1000 == 0:
            print(f"Produced {count} events")
        time.sleep(interval)

    producer.flush(10)
    print(f"Stopped after producing {count} events")


if __name__ == "__main__":
    main()
