from datetime import timedelta
import json
import logging

import pytest
from django.db import OperationalError
from django.utils import timezone
from influxdb_client.rest import ApiException

from graphyard import influx
from graphyard.models import PipelineHeartbeat

pytestmark = pytest.mark.django_db

URL = "/v1/health-auto-export"
TOKEN = "fixture_" * 5
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
DATE = "2026-01-03 14:15:16 +0100"
SAMPLE = {
    "data": {"metrics": [{"name": "body_mass", "data": [{"date": DATE, "qty": 42.5}]}]}
}


@pytest.fixture(autouse=True)
def health_export(settings):
    settings.GRAPHYARD_HEALTH_EXPORT_TOKEN = TOKEN
    settings.INFLUX_BUCKET = "ordinary_metrics"
    settings.INFLUX_ORG = "fixture_org"


@pytest.fixture
def writes(monkeypatch):
    captured = []

    async def exchange(path, params, body, *, write, operation_timeout_seconds):
        assert path == "write" and write
        assert operation_timeout_seconds == influx.WRITE_TOTAL_TIMEOUT_SECONDS
        captured.append((params, body.decode()))

    monkeypatch.setattr(influx, "_v2_exchange", exchange)
    return captured


def push(client, payload, headers=HEADERS):
    return client.post(URL, payload, content_type="application/json", headers=headers)


def test_same_export_uses_same_influx_keys(client, writes):
    payload = {
        "data": {
            "metrics": [
                {
                    "name": "body_mass",
                    "units": "kg",
                    "data": [
                        {"qty": 42.5, "date": DATE, "source": "Fictional scale"},
                        {"qty": 43.5, "date": DATE, "source": "Fictional scale"},
                    ],
                },
                {
                    "name": "heart_rate",
                    "units": "count/min",
                    "data": [{"Min": 50, "Avg": 60, "Max": 70, "date": DATE}],
                },
                {
                    "name": "sleep_analysis",
                    "units": "hr",
                    "data": [{"startDate": DATE, "value": "Core", "qty": 0.5}],
                },
            ],
            "workouts": [
                {
                    "id": "550e8400-e29b-41d4-a716-446655440000",
                    "name": "Running",
                    "start": DATE,
                    "end": "2026-01-03 14:45:16 +0100",
                    "duration": 1800,
                    "heartRateData": [{"date": DATE, "Avg": 60, "units": "count/min"}],
                    "route": [{"timestamp": DATE, "latitude": 1.5, "longitude": 2.5}],
                }
            ],
        }
    }

    assert push(client, payload).status_code == 204
    assert push(client, payload).status_code == 204
    assert writes[0] == writes[1]
    params, body = writes[0]
    assert params == {
        "org": "fixture_org",
        "bucket": "graphyard_health",
        "precision": "ns",
    }
    mass_a, mass_b, heart, sleep, workout = body.splitlines()
    assert mass_a.partition(" ")[0] != mass_b.partition(" ")[0]
    assert "metric=body_mass" in mass_a and "qty=42.5" in mass_a
    assert "avg=60" in heart and "metric=heart_rate" in heart
    assert "metric=sleep_analysis" in sleep and "Core" in sleep
    assert "workout_id=550e8400-e29b-41d4-a716-446655440000" in workout
    assert (
        "duration=1800" in workout
        and "heartRateData" in workout
        and "latitude" in workout
    )
    assert all(row.endswith(" 1767446116000000000") for row in body.splitlines())


def test_distance_backfill_replaces_workout_record_at_same_influx_key(client, writes):
    workout = {
        "id": "550e8400-e29b-41d4-a716-446655440000",
        "name": "Running",
        "start": DATE,
        "end": "2026-01-03 14:45:16 +0100",
        "duration": 1800,
    }
    assert push(client, {"data": {"workouts": [workout]}}).status_code == 204
    workout["distance"] = {"qty": 1300, "units": "m"}
    assert push(client, {"data": {"workouts": [workout]}}).status_code == 204
    (params, old), (again, new) = writes
    assert params == again
    assert (
        old.split(" ", 1)[0]
        == new.split(" ", 1)[0]
        == "health_workout,workout_id=" + workout["id"]
    )
    assert old.rsplit(" ", 1)[1] == new.rsplit(" ", 1)[1]
    assert "distance" not in old and "record_0=" in new and "distance" in new


def test_retry_retains_legacy_workout_and_large_route(client, writes):
    workout = {
        "name": "Walking",
        "start": DATE,
        "end": "2026-01-03 14:45:16 +0100",
        "route": [{"timestamp": DATE, "lat": 1.5, "lon": 2.5}] * 2000,
    }
    assert push(client, {"data": {"workouts": [workout]}}).status_code == 204
    assert push(client, {"data": {"workouts": [workout]}}).status_code == 204
    assert writes[0] == writes[1]
    body = writes[0][1]
    assert "duration=1800" in body and "record_1=" in body


def test_access_requires_configured_dedicated_bearer(client, settings, writes):
    assert push(client, "unread body", {}).status_code == 401
    assert (
        push(
            client, "unread body", {"Authorization": "Bearer fixture_wrong"}
        ).status_code
        == 401
    )
    assert client.get(URL, headers=HEADERS).status_code == 405
    settings.GRAPHYARD_HEALTH_EXPORT_TOKEN = ""
    assert push(client, "unread body").status_code == 404
    assert writes == []


@pytest.mark.parametrize(
    "payload",
    [
        '{"data":{"metrics":[],"metrics":[]}}',
        {"data": {"unrelated": [1]}},
        {
            "data": {
                "metrics": [
                    {"name": "body_mass", "data": [{"date": "unknown", "qty": 3}]}
                ]
            }
        },
        {
            "data": {
                "workouts": [{"name": "Walking", "start": DATE, "end": "yesterday"}]
            }
        },
        '{"data":{"metrics":[{"name":"body_mass","data":[{"date":"2026-01-03T13:15:16Z","qty":NaN}]}]}}',
        '{"data":{"metrics":[{"name":"body_mass","data":[{"date":"2026-01-03T13:15:16Z","qty":1e999}]}]}}',
        *(
            {
                "data": {
                    "daily": [{"name": "step_count", "units": "count", "data": [entry]}]
                }
            }
            for entry in (
                {"date": "2026-02-30", "qty": 1},
                {"date": "2026-1-3", "qty": 1},
                {"date": "20260103", "qty": 1},
                {"date": DATE, "qty": 1},
                {"date": 20260103, "qty": 1},
                {"date": "2026-01-03"},
                {"date": "2026-01-03", "qty": -1},
                {"date": "2026-01-03", "qty": True},
                {"date": "2026-01-03", "qty": "1"},
            )
        ),
    ],
)
def test_malformed_exports_do_not_write(client, writes, payload):
    response = push(client, payload)
    assert response.status_code == 400
    assert response.json() == {"error": "invalid health export"}
    assert writes == []


def test_empty_and_oversized_exports(client, writes, monkeypatch):
    from graphyard import health_auto_export

    assert push(client, {"data": {"metrics": []}}).status_code == 204
    monkeypatch.setattr(health_auto_export, "MAX_BODY_BYTES", 32)
    assert push(client, " " * 33).status_code == 413
    assert (
        client.post(URL, "{}", content_type="text/plain", headers=HEADERS).status_code
        == 415
    )
    assert writes == []


def test_influx_failure_is_retryable_and_redacted(client, monkeypatch, caplog):
    async def exchange(*args, **kwargs):
        raise ApiException(status=400, reason=f"echoed value and {TOKEN}")

    monkeypatch.setattr(influx, "_v2_exchange", exchange)
    payload = {
        "data": {
            "metrics": [{"name": "body_mass", "data": [{"date": DATE, "qty": 42.5}]}]
        }
    }
    with caplog.at_level(logging.WARNING):
        response = push(client, json.dumps(payload))
    assert response.status_code == 503
    assert response.json() == {"error": "health storage unavailable"}
    assert TOKEN not in caplog.text
    assert "echoed value" not in caplog.text
    assert "42.5" not in caplog.text


def test_same_sleep_sample_sent_from_another_timezone(client, writes):
    sample = {
        "date": DATE,
        "start": DATE,
        "endDate": "2026-01-03 14:45:16 +0100",
        "qty": 0.5,
        "value": "Core",
    }
    shifted = {
        **sample,
        "date": "2026-01-03 08:15:16 -0500",
        "start": "2026-01-03 08:15:16 -0500",
        "endDate": "2026-01-03 08:45:16 -0500",
    }
    for reading in (sample, shifted):
        assert (
            push(
                client,
                {"data": {"metrics": [{"name": "sleep_analysis", "data": [reading]}]}},
            ).status_code
            == 204
        )

    first, second = (body.split(" ", 2) for _, body in writes)
    assert first[0] == second[0]
    assert first[-1].endswith(" 1767446116000000000")
    assert second[-1].endswith(" 1767446116000000000")


def test_write_timeout_override_replaces_configured_timeout(settings, monkeypatch):
    settings.INFLUX_URL = "http://influx.invalid:8086"
    settings.INFLUX_TOKEN = "fixture-token"
    settings.INFLUX_ORG = "fixture_org"
    settings.INFLUX_TIMEOUT_MS = 10_000
    seen = []

    class Client:
        def __init__(self, *, timeout, trust_env):
            seen.append(timeout)
            raise RuntimeError("stop before network")

    monkeypatch.setattr(influx.httpx, "AsyncClient", Client)
    for override in (None, 30.0, 0):
        with pytest.raises(RuntimeError):
            influx.write_influx_points([], bucket="b", timeout_seconds=override)
    assert seen == [10.0, 30.0, None]


def test_healthpush_body_samples_preserve_metric_unit_and_quantity(client, writes):
    fields = [
        ("weight_body_mass", "kg", 75.5),
        ("body_fat_percentage", "%", 29.1),
        ("lean_body_mass", "kg", 53.5),
        ("body_mass_index", "count", 24.7),
        ("height", "cm", 175.5),
        ("waist_circumference", "cm", 88.5),
    ]
    for name, units, value in fields:
        sample = {"date": DATE, "source": "Synthetic", "qty": value}
        metric = {"name": name, "units": units, "data": [sample]}
        assert push(client, {"data": {"metrics": [metric]}}).status_code == 204
        line = writes[-1][1]
        assert f"metric={name}," in line and f"units={units} " in line
        assert f"qty={value}," in line and line.rstrip().endswith(
            " 1767446116000000000"
        )


def test_daily_values_are_replaced_by_calendar_day(client, writes):
    def send(*values):
        days = [
            {"date": date, "qty": qty}
            for date, qty in zip(("2026-03-28", "2026-03-29"), values, strict=True)
        ]
        metric = {"name": "step_count", "units": "count", "data": days}
        assert push(client, {"data": {"daily": [metric]}}).status_code == 204
        return writes[-1][1].splitlines()

    first = send(8123, 0)
    # One key per day, also across the change to daylight saving time.
    key = "health_daily,metric=step_count,units=count qty="
    assert first == [key + "8123 1774699200000000000", key + "0 1774785600000000000"]
    assert send(8123, 0) == first
    # A correction replaces the value, null withdraws it.
    assert send(9000.5, None) == [
        key + "9000.5 1774699200000000000",
        key + "-1 1774785600000000000",
    ]


def test_health_reports_only_the_age_of_the_last_stored_export(
    client, settings, writes, monkeypatch
):
    monkeypatch.setattr("graphyard.views.influx_health", lambda: {"status": "pass"})

    def component():
        response = client.get("/v1/health")
        assert "body_mass" not in response.text
        # An old export must not look like a broken monitoring pipeline.
        assert response.json()["status"] == overall
        return response.json()["components"].get("health_export")

    overall = client.get("/v1/health").json()["status"]
    # Nothing that fails or stores nothing counts as an arrival.
    assert push(client, SAMPLE, {}).status_code == 401
    assert push(client, {"data": {"unrelated": [1]}}).status_code == 400
    assert push(client, {"data": {"metrics": []}}).status_code == 204
    assert component() == {"last_success": None, "age_seconds": None}

    assert push(client, SAMPLE).status_code == 204
    heartbeat = PipelineHeartbeat.objects.get(name="health_export")
    assert (heartbeat.last_error, heartbeat.details) == ("", {})
    fresh = component()
    assert set(fresh) == {"last_success", "age_seconds"} and fresh["age_seconds"] < 60

    old = timezone.now() - timedelta(days=4)
    PipelineHeartbeat.objects.update(last_success=old)
    assert component()["last_success"] == old.isoformat()
    assert component()["age_seconds"] >= 4 * 86400
    assert push(client, SAMPLE).status_code == 204
    assert component()["age_seconds"] < 60

    settings.GRAPHYARD_HEALTH_EXPORT_TOKEN = ""
    assert component() is None


def test_failed_heartbeat_keeps_the_stored_export(client, writes, monkeypatch, caplog):
    def locked(*args, **kwargs):
        raise OperationalError("database is locked")

    monkeypatch.setattr("graphyard.health_auto_export.record_heartbeat", locked)
    with caplog.at_level(logging.WARNING):
        assert push(client, SAMPLE).status_code == 204
    assert len(writes) == 1
    assert "Health export heartbeat failed" in caplog.text
    assert "42.5" not in caplog.text
