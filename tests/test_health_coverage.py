"""The overall health must not turn ok while measurements are missing."""

from datetime import UTC, datetime, timedelta

import pytest
from django.utils import timezone

from graphyard import services
from graphyard.models import (
    IngestToken,
    MetricCollectionSpec,
    MetricCollectionSpecType,
    PipelineHeartbeat,
    StatusLevel,
)


@pytest.fixture(autouse=True)
def influx_ready(monkeypatch):
    monkeypatch.setattr("graphyard.views.influx_health", lambda: {"status": "pass"})


def _fresh(*names, now=None):
    for name in names:
        PipelineHeartbeat.objects.create(
            name=name, status=StatusLevel.OK, last_success=now or timezone.now()
        )


def _collector(name, last_status, *, interval=60, enabled=True, has_run=True):
    return MetricCollectionSpec.objects.create(
        name=name,
        spec_type=MetricCollectionSpecType.HTTP_JSON_METRIC,
        interval_seconds=interval,
        enabled=enabled,
        last_status=last_status,
        last_run_at=timezone.now() if has_run else None,
    )


def _collectors_component(client):
    payload = client.get("/v1/health").json()
    component = payload["components"]["pipelines"]["metric_collectors"]
    assert payload["status"] == component["status"]
    return component


def _post(client, body):
    token = IngestToken(name="collector")
    token.set_token("synthetic-token")
    token.save()
    return client.post(
        "/v1/metrics",
        data=body,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer synthetic-token",
    )


@pytest.mark.django_db
@pytest.mark.parametrize("body", ["[]", '{"metrics": []}'])
def test_empty_ingest_does_not_clear_a_failed_write(client, body):
    _fresh("metric_collectors", "condition_evaluator")
    failed_at = timezone.now() - timedelta(minutes=5)
    PipelineHeartbeat.objects.create(
        name="metric_ingest",
        status=StatusLevel.CRITICAL,
        last_success=failed_at,
        last_error="synthetic write failure",
    )

    response = _post(client, body)

    assert response.status_code == 202
    assert response.json() == {"status": "accepted", "ingested": 0}
    heartbeat = PipelineHeartbeat.objects.get(name="metric_ingest")
    assert heartbeat.status == StatusLevel.CRITICAL
    assert heartbeat.last_success == failed_at
    assert heartbeat.last_error == "synthetic write failure"
    assert client.get("/v1/health").json()["status"] == "critical"


@pytest.mark.django_db
def test_empty_ingest_leaves_a_healthy_pipeline_alone(client):
    _fresh("metric_ingest", "metric_collectors", "condition_evaluator")

    assert _post(client, "[]").status_code == 202
    assert client.get("/v1/health").json()["status"] == "ok"


@pytest.mark.django_db
def test_ingest_without_a_written_point_is_no_success(client, monkeypatch):
    monkeypatch.setattr("graphyard.views.write_points", lambda points: 0)
    touched = []
    monkeypatch.setattr(
        "graphyard.views.touch_registry_from_points",
        lambda points, **kwargs: touched.append(points),
    )
    body = (
        '[{"metric": "synthetic.value", "value": 1, "host": "synthetic-host",'
        f' "ts": "{timezone.now().isoformat()}"}}]'
    )

    response = _post(client, body)

    assert response.status_code == 202
    assert response.json()["ingested"] == 0
    assert touched == []
    assert not PipelineHeartbeat.objects.filter(name="metric_ingest").exists()


@pytest.mark.django_db
def test_failing_slow_collector_stays_visible_between_its_runs(client, monkeypatch):
    start = datetime(2026, 3, 4, 12, tzinfo=UTC)
    current = [start]
    monkeypatch.setattr(services.timezone, "now", lambda: current[0])
    for name, interval in (("fast", 60), ("slow", 300)):
        MetricCollectionSpec.objects.create(
            name=name,
            spec_type=MetricCollectionSpecType.HTTP_JSON_METRIC,
            interval_seconds=interval,
        )
    broken = {"slow"}

    def collect(item):
        if item.name in broken:
            return StatusLevel.CRITICAL, 0, 0, "synthetic failure"
        return StatusLevel.OK, 1, 0, ""

    monkeypatch.setattr(services, "_run_single_metric_collection_spec", collect)
    _fresh("metric_ingest", "condition_evaluator", now=start)

    seen = []
    for minute in range(12):
        current[0] = start + timedelta(minutes=minute)
        if minute == 7:
            broken.clear()
        services.run_metric_collection_specs_once(due_only=True)
        seen.append(_collectors_component(client)["status"])

    # Broken from minute 0; the first good run after the repair is minute 10.
    assert seen == ["warning"] * 10 + ["ok"] * 2


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("results", "expected"),
    [
        (["ok", "ok"], "ok"),
        (["ok", "warning"], "warning"),
        (["ok", "critical"], "warning"),
        (["warning", "critical"], "warning"),
        (["critical", "critical"], "critical"),
        ([], "ok"),
    ],
)
def test_health_covers_the_last_result_of_every_collector(client, results, expected):
    _fresh("metric_ingest", "metric_collectors", "condition_evaluator")
    for index, status in enumerate(results):
        _collector(f"synthetic-{index}", status)

    assert _collectors_component(client)["status"] == expected


@pytest.mark.django_db
def test_disabled_and_never_run_collectors_raise_no_alarm(client):
    _fresh("metric_ingest", "metric_collectors", "condition_evaluator")
    _collector("healthy", StatusLevel.OK)
    _collector("disabled", StatusLevel.CRITICAL, enabled=False)
    # A new row starts with the model default `warning` before its first run.
    _collector("new", StatusLevel.WARNING, has_run=False)

    assert _collectors_component(client)["status"] == "ok"


@pytest.mark.django_db
def test_failing_collectors_are_named_only_after_login(client, django_user_model):
    _fresh("metric_ingest", "metric_collectors", "condition_evaluator")
    _collector("healthy", StatusLevel.OK)
    for index in range(7):
        _collector(f"synthetic-private-{index}", StatusLevel.CRITICAL)

    assert "synthetic-private" not in client.get("/v1/health").content.decode()

    client.force_login(django_user_model.objects.create_user(username="synthetic"))
    message = _collectors_component(client)["message"]
    assert message == (
        "7 of 8 collectors not ok in their last run: synthetic-private-0, "
        "synthetic-private-1, synthetic-private-2, synthetic-private-3, "
        "synthetic-private-4, ..."
    )
    page = client.get("/").content.decode()
    assert message in page
