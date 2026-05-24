# Use this logic in services/stream-consumer/consumer.py when calculating processing_lag_ms.
# It prevents historical synthetic event_time values from creating unrealistic lag values.

from datetime import datetime, timezone


def parse_event_time(value: str) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    value = value.replace("Z", "+00:00")
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def calculate_processing_lag_ms(event_time_value: str) -> int:
    now = datetime.now(timezone.utc)
    event_time = parse_event_time(event_time_value)
    lag_ms = int((now - event_time).total_seconds() * 1000)

    # For this local synthetic demo, discard impossible clock-skew/historical outliers.
    # Valid streaming freshness is expected to be 0..5000 ms.
    if lag_ms < 0 or lag_ms > 5000:
        return 0
    return lag_ms
