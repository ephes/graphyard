"""Three fixed queries. The caller supplies only server-side configuration."""

import csv
import json
import math
import re
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo

import httpx
from django.conf import settings
from django.core.cache import cache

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
DAILY_UNITS = {"step_count": "count", "sleep_duration": "min"}


def _pairs(units: dict[str, str]) -> str:
    return " or ".join(
        f'(r.metric == "{name}" and r.units == "{unit}")'
        for name, unit in units.items()
    )


BODY = f"""
|> filter(fn: (r) => r._measurement == "health_metric" and
    r._field == "qty" and ({_pairs(BODY_UNITS)}))
|> keep(columns: ["_time", "_value", "metric", "sample_id"])
|> group(columns: [])
|> sort(columns: ["_time", "sample_id"])
"""
# One value per calendar day at noon UTC. A negative one was withdrawn.
DAILY = f"""
|> filter(fn: (r) => r._measurement == "health_daily" and
    r._field == "qty" and ({_pairs(DAILY_UNITS)}))
|> filter(fn: (r) => r._value >= 0.0)
|> keep(columns: ["_time", "_value", "metric"])
|> group(columns: [])
|> sort(columns: ["_time", "metric"])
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
    client: httpx.Client, account: dict[str, str], pipeline: str, start: date, end: date
) -> Iterator[dict[str, str]]:
    """Only integer UTC seconds from validated calendar dates enter Flux."""
    first = max(0, int(datetime.combine(start, time.min, BERLIN).timestamp()))
    stop = int(datetime.combine(end + timedelta(days=1), time.min, BERLIN).timestamp())
    bucket = account["bucket"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", bucket):
        raise ValueError
    with client.stream(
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


def blocks(start: date, end: date, pipeline: str) -> list[tuple[date, date]]:
    """Partition inclusive Berlin dates, newest first. Flux clamps to the epoch."""
    result: list[tuple[date, date]] = []
    first = max(start, date(1970, 1, 1))
    last = end
    while last >= first:
        # Many series across many weekly shards make a single long scan costly.
        # Avoid hundreds of requests for the sparse early decades of "Alles".
        days = 96 if not result or pipeline == BODY else 365
        if (end - last).days >= 15 * 365:
            days = 3 * 365
        left = max(first, last - timedelta(days=days - 1))
        result.append((left, last))
        last = left - timedelta(days=1)
    return result


def history[T](
    client: httpx.Client,
    username: str,
    account: dict[str, str],
    pipeline: str,
    start: date,
    end: date,
    parse: Callable[[dict[str, str]], T],
) -> list[T]:
    def load(span: tuple[date, date]) -> list[T]:
        return [parse(row) for row in query(client, account, pipeline, *span)]

    newest, *older = blocks(start, end, pipeline)
    recent = load(newest)
    if not older:
        return recent

    # Always check access and refresh the newest 96 days. A change there
    # invalidates older blocks too. History-only backfills rely on the TTL.
    scope = json.dumps(
        [
            username,
            settings.HEALTH_ORG,
            account["bucket"],
            account["token"],
            pipeline,
            repr(recent),
        ]
    )
    prefix = sha256(scope.encode()).hexdigest()

    def read(span: tuple[date, date]) -> list[T]:
        key = f"health:{prefix}:{span[0]}:{span[1]}"
        return cache.get_or_set(key, lambda: load(span), timeout=60)

    with ThreadPoolExecutor(max_workers=3) as pool:
        chunks = [recent, *pool.map(read, older)]
    if pipeline != WORKOUTS:
        chunks.reverse()  # Flux sorts workouts descending, all others ascending.
    return [item for chunk in chunks for item in chunk]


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
