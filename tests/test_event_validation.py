from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from services.stream_consumer.validators import IncomingEvent


def test_valid_event():
    event = IncomingEvent(
        event_id="evt_1",
        event_type="viewer_joined",
        event_domain="viewer",
        event_time=datetime.now(timezone.utc),
        user_id="user_1",
        creator_id="creator_1",
        stream_id="stream_1",
    )
    assert event.event_type == "viewer_joined"


def test_invalid_event_empty_type():
    with pytest.raises(ValidationError):
        IncomingEvent(
            event_id="evt_1",
            event_type="",
            event_domain="viewer",
            event_time=datetime.now(timezone.utc),
        )
