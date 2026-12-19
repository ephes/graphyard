"""Two fixed queries. The caller supplies only server-side configuration."""

import csv
import io
import re
from collections import Counter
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
    (r._field == "name" or r._field == "duration"))
|> pivot(rowKey: ["_time", "workout_id"], columnKey: ["_field"], valueColumn: "_value")
|> filter(fn: (r) => exists r.name)
|> keep(columns: ["_time", "workout_id", "name", "duration"])
|> group(columns: [])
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


def weight_context(rows: list[dict[str, str]]) -> dict:
    samples = [(local(row["_time"]), float(row["_value"])) for row in rows]
    if not samples:
        return {}
    values = [value for _, value in samples]
    low, high = min(values), max(values)
    start, end = samples[0][0].timestamp(), samples[-1][0].timestamp()
    points = []
    for when, value in samples:
        x = (
            320
            if start == end
            else 8 + 624 * (when.timestamp() - start) / (end - start)
        )
        y = 100 if low == high else 192 - 184 * (value - low) / (high - low)
        points.append((f"{x:.2f}", f"{y:.2f}"))
    return {
        "samples": reversed(samples),
        "points": points,
        "low": low,
        "high": high,
        "first": samples[0][0],
        "last": samples[-1][0],
    }


def workout_context(rows: list[dict[str, str]]) -> dict:
    counts: Counter[tuple[int, int, str]] = Counter()
    workouts = []
    for row in rows:
        when, name = local(row["_time"]), row["name"]
        year, week, _ = when.isocalendar()
        counts[year, week, name] += 1
        duration = "–"
        if row.get("duration"):
            minutes, seconds = divmod(round(float(row["duration"])), 60)
            hours, minutes = divmod(minutes, 60)
            duration = f"{hours}:{minutes:02}:{seconds:02}"
        workouts.append((when, name, duration))
    return {"weeks": sorted(counts.items(), reverse=True), "workouts": workouts}
