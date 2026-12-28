"""Private, write-only REST receiver for Health Auto Export JSON."""

from datetime import UTC, date, datetime
from hashlib import sha256
from hmac import compare_digest
import json
import logging
import math
from typing import Any

from django.conf import settings
from django.db import DatabaseError
from django.http import HttpRequest, HttpResponse, JsonResponse, UnreadablePostError
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST
from influxdb_client import Point

from .influx import WRITE_TOTAL_TIMEOUT_SECONDS, write_influx_points
from .models import StatusLevel
from .services import record_heartbeat

MAX_BODY_BYTES = 4 * 1024 * 1024
HEALTH_BUCKET = "graphyard_health"
# Holds only when the last export was stored. `/v1/health` reports its age.
HEARTBEAT_NAME = "health_export"
# A first sync sends years of history; InfluxDB creates one shard per week of it
# on first write, which can take longer than INFLUX_TIMEOUT_MS. Wait up to the
# fixed write cap instead of answering 503 and having the phone resend.
HEALTH_WRITE_TIMEOUT_SECONDS = WRITE_TOTAL_TIMEOUT_SECONDS
# InfluxDB 2 limits a string field to 64 KiB. Canonical JSON is ASCII.
RECORD_FIELD_SIZE = 32 * 1024
# Replaces a daily value that no longer exists in Apple Health.
NO_DAILY_VALUE = -1
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SAMPLE_TIME_KEYS = (
    "date",
    "start",
    "startDate",
    "end",
    "endDate",
    "sleepStart",
    "sleepEnd",
    "inBedStart",
    "inBedEnd",
)
logger = logging.getLogger(__name__)


def _object(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError
    return value


def _array(value: object) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError
    return value


def _tag_text(value: object, *, optional: bool = False) -> str:
    if optional and value in (None, ""):
        return ""
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ValueError
    if not value.isprintable():
        raise ValueError
    return value


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError
    try:
        # The app's usual format has a space before its numeric UTC offset.
        timestamp = datetime.strptime(value, "%Y-%m-%d %H:%M:%S %z")
    except ValueError:
        timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise ValueError
    utc = timestamp.astimezone(UTC)
    delta = utc - EPOCH
    nanos = (delta.days * 86400 + delta.seconds) * 10**9 + delta.microseconds * 1000
    if not -9223372036854775806 <= nanos <= 9223372036854775806:
        raise ValueError
    return utc


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _identity(serialized: str) -> str:
    return sha256(serialized.encode("ascii")).hexdigest()


def _record(point: Point, serialized: str) -> Point:
    # Each record stays a single Influx point, even when a workout has a long
    # route. The count delimits the current record after a shorter replacement.
    count = (len(serialized) + RECORD_FIELD_SIZE - 1) // RECORD_FIELD_SIZE
    point.field("record_chunks", count)
    for index in range(count):
        start = index * RECORD_FIELD_SIZE
        point.field(f"record_{index}", serialized[start : start + RECORD_FIELD_SIZE])
    return point


def _finite_number(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError
    return number


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _metric_points(metric: dict[str, Any]) -> list[Point]:
    name = _tag_text(metric["name"])
    units = _tag_text(metric.get("units"), optional=True)
    points = []
    for item in _array(metric["data"]):
        sample = _object(item)
        time_key = next(
            (key for key in ("date", "start", "startDate") if key in sample), "date"
        )
        timestamp = _timestamp(sample[time_key])
        # An export may contain several different samples from one source in
        # the same second. Only identical samples should share an Influx key.
        identity_fields = dict(sample)
        for key in SAMPLE_TIME_KEYS:
            if key != time_key and sample.get(key) not in (None, ""):
                identity_fields[key] = _timestamp(sample[key]).isoformat()
        identity_fields[time_key] = timestamp.isoformat()
        identity = _canonical(identity_fields)
        point = (
            Point("health_metric")
            .tag("metric", name)
            .tag("units", units)
            .tag("sample_id", _identity(identity))
            .time(timestamp)
        )
        for field in ("qty", "Min", "Avg", "Max", "systolic", "diastolic"):
            value = sample.get(field)
            if type(value) in (int, float):
                point.field(field.lower(), _finite_number(str(value)))
        points.append(_record(point, _canonical(sample)))
    return points


def _daily_points(metric: dict[str, Any]) -> list[Point]:
    """One replaceable value per calendar day. The latest export wins."""
    name = _tag_text(metric["name"])
    units = _tag_text(metric["units"])
    points = []
    for item in _array(metric["data"]):
        entry = _object(item)
        day = _tag_text(entry["date"])
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError
        qty = entry["qty"]
        if qty is None:
            # InfluxDB cannot store null over a number.
            qty = NO_DAILY_VALUE
        elif type(qty) not in (int, float) or qty < 0:
            raise ValueError
        points.append(
            Point("health_daily")
            .tag("metric", name)
            .tag("units", units)
            .field("qty", _finite_number(str(qty)))
            # Noon stays on the same calendar day in every European time zone.
            .time(_timestamp(f"{day}T12:00:00+00:00"))
        )
    return points


def _workout_point(workout: dict[str, Any]) -> Point:
    name = _tag_text(workout["name"])
    start = _timestamp(workout["start"])
    end = _timestamp(workout["end"])
    if end < start:
        raise ValueError
    duration = workout.get("duration", (end - start).total_seconds())
    if type(duration) not in (int, float):
        raise ValueError
    # Legacy exports may omit the app's workout ID.
    workout_id = _tag_text(workout.get("id"), optional=True) or _identity(
        _canonical([name, start.isoformat(), end.isoformat()])
    )
    point = (
        Point("health_workout")
        .tag("workout_id", workout_id)
        .field("name", name)
        .field("duration", _finite_number(str(duration)))
        .time(start)
    )
    return _record(point, _canonical(workout))


def _decode_points(body: bytes) -> list[Point]:
    export = json.loads(
        body.decode("utf-8"),
        parse_float=_finite_number,
        parse_constant=_finite_number,
        object_pairs_hook=_unique_object,
    )
    data = _object(_object(export)["data"])
    if data.keys() - {"metrics", "workouts", "daily"}:
        raise ValueError
    points = []
    for metric in _array(data.get("metrics", [])):
        points.extend(_metric_points(_object(metric)))
    for metric in _array(data.get("daily", [])):
        points.extend(_daily_points(_object(metric)))
    points.extend(
        _workout_point(_object(workout)) for workout in _array(data.get("workouts", []))
    )
    return points


@csrf_exempt
@never_cache
@require_POST
def ingest(request: HttpRequest) -> HttpResponse:
    token: str = settings.GRAPHYARD_HEALTH_EXPORT_TOKEN
    if not token:
        return HttpResponse(status=404)
    scheme, _, supplied = request.headers.get("Authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not compare_digest(
        supplied.encode("utf-8"), token.encode("utf-8")
    ):
        return JsonResponse(
            {"error": "invalid health export credential"},
            status=401,
            headers={"WWW-Authenticate": "Bearer"},
        )
    if request.content_type != "application/json":
        return JsonResponse({"error": "application/json required"}, status=415)

    try:
        body = request.read(MAX_BODY_BYTES + 1)
        if len(body) > MAX_BODY_BYTES:
            return JsonResponse({"error": "health export too large"}, status=413)
        points = _decode_points(body)
    except (ValueError, KeyError, OverflowError, RecursionError, UnreadablePostError):
        return JsonResponse({"error": "invalid health export"}, status=400)

    if points:
        try:
            write_influx_points(
                points,
                bucket=HEALTH_BUCKET,
                timeout_seconds=HEALTH_WRITE_TIMEOUT_SECONDS,
            )
        except Exception:
            # Influx failure diagnostics can echo submitted line protocol.
            logger.warning("Health export storage failed")
            return JsonResponse({"error": "health storage unavailable"}, status=503)
        try:
            record_heartbeat(HEARTBEAT_NAME, status=StatusLevel.OK, success=True)
        except DatabaseError:
            # The export is stored. A resend would not help.
            logger.warning("Health export heartbeat failed")
    return HttpResponse(status=204)
