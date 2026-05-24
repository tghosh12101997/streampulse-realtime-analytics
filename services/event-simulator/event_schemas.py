from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict
from uuid import uuid4

from pydantic import BaseModel, Field


class StreamingEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: str
    event_domain: str
    event_time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    user_id: str = ""
    creator_id: str
    stream_id: str
    session_id: str = ""
    country: str = "DE"
    device: str = "web"
    category: str = "gaming"
    amount_eur: float = 0.0
    message_length: int = 0
    video_quality: str = "1080p"
    metadata: Dict[str, Any] = Field(default_factory=dict)
