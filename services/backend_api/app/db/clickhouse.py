from __future__ import annotations

import math
import os
from functools import lru_cache

import clickhouse_connect
import pandas as pd
from dotenv import load_dotenv

load_dotenv()


@lru_cache(maxsize=1)
def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "streampulse"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "streampulse"),
        database=os.getenv("CLICKHOUSE_DATABASE", "streampulse"),
    )


def query_df(sql: str):
    return get_client().query_df(sql)


def _clean_json_value(value):
    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except TypeError:
        pass

    if isinstance(value, float):
        if not math.isfinite(value):
            return None

    # Convert pandas timestamps/dates to strings for JSON compatibility.
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:
            return str(value)

    return value


def query_json(sql: str):
    df = query_df(sql)
    records = df.to_dict(orient="records")
    return [
        {key: _clean_json_value(value) for key, value in row.items()}
        for row in records
    ]
