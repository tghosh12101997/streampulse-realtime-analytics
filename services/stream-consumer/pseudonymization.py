from __future__ import annotations

import hashlib
import os

from dotenv import load_dotenv

load_dotenv()


def pseudonymize_user_id(user_id: str) -> str:
    if not user_id:
        return ""
    salt = os.getenv("PSEUDONYMIZATION_SALT", "change-me-before-production")
    return hashlib.sha256(f"{salt}:{user_id}".encode("utf-8")).hexdigest()
