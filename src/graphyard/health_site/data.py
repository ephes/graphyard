"""Two fixed queries. The caller supplies only server-side configuration."""

import csv
import io
import json
import math
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx
from django.conf import settings

BERLIN = ZoneInfo("Europe/Berlin")

WEIGHT = """
|> filter(fn: (r) => r._measurement == "health_metric" and
    r.metric == "weight_body_mass" and r.units == "kg" and r._field == "qty")
|> keep(columns: ["_time", "_value", "sample_id"])
|> group(columns: [])
|> sort(columns: ["_time", "sample_id"])
"""
WORKOUTS = """
|> filter(fn: (r) => r._measurement == "health_workout" and
    (r._field == "name" or r._field == "duration" or r._field =~ /^record_(chunks|[0-9]+)$/))
|> keep(columns: ["_time", "workout_id", "_field", "_value"])
|> toString()
|> group(columns: [])
|> pivot(rowKey: ["_time", "workout_id"], columnKey: ["_field"], valueColumn: "_value")
|> filter(fn: (r) => exists r.name)
|> sort(columns: ["_time", "workout_id"], desc: true)
"""


def query(account: dict[str, str], pipeline: str) -> list[dict[str, str]]:
    bucket = account["bucket"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", bucket):
        raise ValueError
    response = httpx.post(
        "http://127.0.0.1:8086/api/v2/query",
        params={"org": settings.HEALTH_ORG},
        headers={
            "Authorization": "Token " + account["token"],
            "Accept": "application/csv",
        },
        json={
            "query": f'from(bucket: "{bucket}") |> range(start: 0)' + pipeline,
            "dialect": {"annotations": [], "header": True},
        },
        timeout=30,
        trust_env=False,
    )
    response.raise_for_status()
    # Both queries return a single table. Reject partial CSV with an inline error.
    reader = csv.DictReader(io.StringIO(response.text, newline=""))
    if reader.fieldnames and "_time" not in reader.fieldnames:
        raise ValueError
    return list(reader)


def local(timestamp: str) -> datetime:
    return datetime.fromisoformat(timestamp).astimezone(BERLIN)


def distance_km(row: dict[str, str]) -> float | None:
    """Use only the declared chunks (shorter replacements leave old fields)."""
    try:
        count = int(row["record_chunks"])
        if not 0 < count <= len(row):
            return None
        record = json.loads("".join(row[f"record_{i}"] for i in range(count)))
        distance = record["distance"]
        qty = distance["qty"]
        if type(qty) not in (int, float):
            return None
        km = (
            qty
            * {"km": 1.0, "m": 0.001, "mi": 1.609344, "yd": 0.0009144}[
                distance["units"]
            ]
        )
        return km if math.isfinite(km) and km > 0 else None
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return None
