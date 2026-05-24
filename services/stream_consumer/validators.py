from __future__ import annotations

from datetime import datetime
from typing import Any, Dict

from pydantic import BaseModel, Field, field_validator


class IncomingEvent(BaseModel):
    event_id: str
    event_type: str
    event_domain: str
    event_time: datetime
    user_id: str = ""
    creator_id: str = ""
    stream_id: str = ""
    session_id: str = ""
    country: str = ""
    device: str = ""
    category: str = ""
    amount_eur: float = 0.0
    message_length: int = 0
    video_quality: str = ""
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id", "event_type", "event_domain")
    @classmethod
    def must_not_be_empty(cls, value: str) -> str:
        if not value:
            raise ValueError("required field cannot be empty")
        return value
