from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone
from uuid import uuid4

from dotenv import load_dotenv

from services.backend_api.app.db.clickhouse import get_client

load_dotenv()


def pseudonymize_user_id(user_id: str) -> str:
    salt = os.getenv("PSEUDONYMIZATION_SALT", "change-me-before-production")
    return hashlib.sha256(f"{salt}:{user_id}".encode("utf-8")).hexdigest()


def register_deletion_request(user_id: str, reason: str = "user_request") -> dict:
    user_hash = pseudonymize_user_id(user_id)
    request_id = str(uuid4())
    client = get_client()
    now = datetime.now(timezone.utc)
    client.insert(
        "gdpr_deletion_requests",
        [[request_id, user_hash, reason, now, now]],
        column_names=["request_id", "user_hash", "reason", "requested_at", "processed_at"],
    )
    return {"request_id": request_id, "user_hash": user_hash, "status": "registered"}
