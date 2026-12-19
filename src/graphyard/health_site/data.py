"""Two fixed queries. The caller supplies only server-side configuration."""

import csv
import json
import math
import re
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import httpx
from django.conf import settings

BERLIN = ZoneInfo("Europe/Berlin")

# Only these metric/unit pairs enter the dashboard. No form values in the filter.
BODY_UNITS = {
    "weight_body_mass": "kg",
    "body_fat_percentage": "%",
    "lean_body_mass": "kg",
    "body_mass_index": "count",
    "height": "cm",
    "waist_circumference": "cm",
}
_BODY_FILTER = " or ".join(
    f'(r.metric == "{name}" and r.units == "{unit}")'
    for name, unit in BODY_UNITS.items()
)
BODY = f"""
|> filter(fn: (r) => r._measurement == "health_metric" and
    r._field == "qty" and ({_BODY_FILTER}))
|> keep(columns: ["_time", "_value", "metric", "sample_id"])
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


def query(
    account: dict[str, str], pipeline: str, start: date, end: date
) -> Iterator[dict[str, str]]:
    """Only integer UTC seconds from validated calendar dates enter Flux."""
    first = max(0, int(datetime.combine(start, time.min, BERLIN).timestamp()))
    stop = int(datetime.combine(end + timedelta(days=1), time.min, BERLIN).timestamp())
    bucket = account["bucket"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", bucket):
        raise ValueError
    with httpx.stream(
        "POST",
        "http://127.0.0.1:8086/api/v2/query",
        params={"org": settings.HEALTH_ORG},
        headers={
            "Authorization": "Token " + account["token"],
            "Accept": "application/csv",
        },
        json={
            "query": f'from(bucket: "{bucket}") |> range(start: {first}, stop: {stop})'
            + pipeline,
            "dialect": {"annotations": [], "header": True},
        },
        timeout=30,
        trust_env=False,
    ) as response:
        response.raise_for_status()
        # Do not keep whole routes or pulse series in memory across workouts.
        reader = csv.DictReader(response.iter_lines(), strict=True)
        if reader.fieldnames and "_time" not in reader.fieldnames:
            raise ValueError
        for row in reader:
            if not row.get("_time"):
                raise ValueError
            yield row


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
