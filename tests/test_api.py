from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import pytest
from django.contrib.auth.hashers import make_password
from django.db import OperationalError
from django.urls import reverse

from graphyard.models import (
    ConditionDefinition,
    IngestToken,
    LEGACY_FAST_TOKEN_HASH_PREFIXES,
    PREFERRED_FAST_TOKEN_HASH_PREFIX,
    StatusLevel,
)


@pytest.mark.django_db
def test_metrics_endpoint_requires_bearer_token(client):
    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "cpu.usage_percent",
            "value": 21.2,
            "tags": {"core": "all"},
        }
    ]
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
    )

    assert response.status_code == 401


@pytest.mark.django_db
def test_metrics_endpoint_logs_auth_rejection_count(client, caplog):
    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "cpu.usage_percent",
            "value": 21.2,
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
    )

    assert response.status_code == 401
    assert any(
        "metrics_ingest_rejected category=auth rejected_requests=1 rejected_count=1"
        in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.django_db
def test_metrics_endpoint_accepts_valid_token(client, monkeypatch):
    ingest_token = IngestToken(name="macmini")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    captured = {"count": 0}

    def fake_write_points(points):
        captured["count"] = len(points)
        return len(points)

    monkeypatch.setattr("graphyard.views.write_points", fake_write_points)

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "service": "mastodon",
            "metric": "disk.used_percent",
            "value": 79.1,
            "tags": {"mount": "/"},
        }
    ]
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert response.json()["ingested"] == 1
    assert captured["count"] == 1

    ingest_token.refresh_from_db()
    assert ingest_token.token_hash.startswith(f"{PREFERRED_FAST_TOKEN_HASH_PREFIX}$")
    assert ingest_token.last_used_at is not None


@pytest.mark.django_db
def test_metrics_endpoint_accepts_vector_batched_list_payload(client, monkeypatch):
    ingest_token = IngestToken(name="macmini")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    captured = {"count": 0, "metrics": []}

    def fake_write_points(points):
        captured["count"] = len(points)
        captured["metrics"] = [item.metric for item in points]
        return len(points)

    monkeypatch.setattr("graphyard.views.write_points", fake_write_points)

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "service": "host_metrics",
            "metric": "host.cpu_seconds_total",
            "value": 123.0,
            "tags": {"collector": "vector.host_metrics", "metric_kind": "counter"},
        },
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "service": "host_metrics",
            "metric": "host.memory_available_bytes",
            "value": 2048.0,
            "tags": {"collector": "vector.host_metrics", "metric_kind": "gauge"},
        },
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "service": "host_metrics",
            "metric": "host.filesystem_used_ratio",
            "value": 0.42,
            "tags": {
                "collector": "vector.host_metrics",
                "metric_kind": "gauge",
                "mountpoint": "/",
            },
        },
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert response.json()["ingested"] == 3
    assert captured["count"] == 3
    assert captured["metrics"] == [
        "host.cpu_seconds_total",
        "host.memory_available_bytes",
        "host.filesystem_used_ratio",
    ]


@pytest.mark.django_db
@pytest.mark.parametrize("ending", ["", "\n"])
def test_metrics_endpoint_accepts_ndjson_batch_of_one(client, monkeypatch, ending):
    token = IngestToken(name="default", enabled=True)
    token.set_token("secret-token")
    token.save()
    written = []
    monkeypatch.setattr(
        "graphyard.views.write_points", lambda points: written.extend(points) or 1
    )
    point = {
        "ts": "2026-03-04T12:00:00Z",
        "host": "macmini",
        "metric": "cpu.usage",
        "value": 0.42,
    }

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=json.dumps(point) + ending,
        content_type="application/x-ndjson",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202, response.content
    assert [item.metric for item in written] == ["cpu.usage"]


@pytest.mark.django_db
def test_metrics_endpoint_accepts_vector_batched_ndjson_payload(client, monkeypatch):
    ingest_token = IngestToken(name="macmini")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    captured = {"count": 0, "metrics": []}

    def fake_write_points(points):
        captured["count"] = len(points)
        captured["metrics"] = [item.metric for item in points]
        return len(points)

    monkeypatch.setattr("graphyard.views.write_points", fake_write_points)

    ndjson_payload = "\n".join(
        [
            '{"ts":"2026-03-04T12:00:00Z","host":"macmini","service":"host_metrics","metric":"host.cpu_seconds_total","value":123.0}',
            '{"ts":"2026-03-04T12:00:00Z","host":"macmini","service":"host_metrics","metric":"host.memory_available_bytes","value":2048.0}',
            '{"ts":"2026-03-04T12:00:00Z","host":"macmini","service":"host_metrics","metric":"host.filesystem_used_ratio","value":0.42}',
        ]
    )

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=ndjson_payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert response.json()["ingested"] == 3
    assert captured["count"] == 3
    assert captured["metrics"] == [
        "host.cpu_seconds_total",
        "host.memory_available_bytes",
        "host.filesystem_used_ratio",
    ]


@pytest.mark.django_db
def test_metrics_endpoint_upgrades_legacy_token_hash(client, monkeypatch):
    ingest_token = IngestToken.objects.create(
        name="macmini",
        token_hash=make_password("legacy-secret"),
    )
    assert not ingest_token.token_hash.startswith("sha256$")

    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "disk.used_percent",
            "value": 79.1,
        }
    ]
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer legacy-secret",
    )

    assert response.status_code == 202

    ingest_token.refresh_from_db()
    assert ingest_token.token_hash.startswith(f"{PREFERRED_FAST_TOKEN_HASH_PREFIX}$")
    assert ingest_token.last_used_at is not None


@pytest.mark.django_db
def test_metrics_endpoint_upgrades_legacy_fast_hash_prefix(client, monkeypatch):
    legacy_prefix = LEGACY_FAST_TOKEN_HASH_PREFIXES[0]
    digest = hashlib.sha256("legacy-fast-secret".encode("utf-8")).hexdigest()
    ingest_token = IngestToken.objects.create(
        name="macmini",
        token_hash=f"{legacy_prefix}${digest}",
    )
    assert ingest_token.token_hash.startswith(f"{legacy_prefix}$")

    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "disk.used_percent",
            "value": 79.1,
        }
    ]
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer legacy-fast-secret",
    )

    assert response.status_code == 202

    ingest_token.refresh_from_db()
    assert ingest_token.token_hash.startswith(f"{PREFERRED_FAST_TOKEN_HASH_PREFIX}$")


@pytest.mark.django_db
def test_metrics_endpoint_throttles_last_used_updates(client, monkeypatch):
    ingest_token = IngestToken(name="macmini")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "disk.used_percent",
            "value": 79.1,
        }
    ]

    first_response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )
    assert first_response.status_code == 202

    ingest_token.refresh_from_db()
    first_last_used_at = ingest_token.last_used_at
    assert first_last_used_at is not None

    second_response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )
    assert second_response.status_code == 202

    ingest_token.refresh_from_db()
    assert ingest_token.last_used_at == first_last_used_at


@pytest.mark.django_db
def test_metrics_endpoint_rejects_unknown_subject_type(client, monkeypatch):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "metric": "ha.sensor.office_temperature",
            "value": 22.1,
            "subject_type": "unknown_thing",
            "subject_id": "office_temperature",
            "source_system": "homeassistant",
            "source_instance": "ha-main",
            "collector_service": "graphyard-agent",
            "collector_host": "macmini",
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 400
    assert "subject_type" in response.json()["error"]


@pytest.mark.django_db
def test_metrics_endpoint_logs_parse_rejection_count(client, monkeypatch, caplog):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "host.cpu_seconds_total",
            "value": "not-a-number",
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 400
    assert any(
        "metrics_ingest_rejected category=parse parse_rejected=1 normalization_rejected=0 rejected_count=1"
        in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.django_db
def test_metrics_endpoint_logs_json_decode_parse_rejection_count(
    client, monkeypatch, caplog
):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    captured_details: dict[str, object] = {}

    def fake_record_heartbeat_safe(*args, **kwargs):  # noqa: ANN002, ANN003
        del args
        captured_details.update(kwargs.get("details", {}))

    monkeypatch.setattr(
        "graphyard.views._record_heartbeat_safe",
        fake_record_heartbeat_safe,
    )

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data="this-is-not-json",
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 400
    assert response.json()["error"] == "Invalid JSON payload"
    assert captured_details["category"] == "parse"
    assert captured_details["parse_rejected"] == 1
    assert captured_details["normalization_rejected"] == 0
    assert captured_details["rejected_count"] == 1
    assert captured_details["total_metrics"] == 0
    assert any(
        "metrics_ingest_rejected category=parse parse_rejected=1 normalization_rejected=0 rejected_count=1 total_metrics=0"
        in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.django_db
def test_metrics_endpoint_logs_normalization_rejection_count(
    client, monkeypatch, caplog
):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "metric": "ha.sensor.office_temperature",
            "value": 22.1,
            "subject_type": "unknown_thing",
            "subject_id": "office_temperature",
            "source_system": "homeassistant",
            "source_instance": "ha-main",
            "collector_service": "graphyard-agent",
            "collector_host": "macmini",
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 400
    assert any(
        "metrics_ingest_rejected category=normalization parse_rejected=0 normalization_rejected=1 rejected_count=1"
        in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.django_db
def test_metrics_endpoint_normalizes_subject_id(client, monkeypatch):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    captured: dict[str, object] = {}

    def fake_write_points(points):
        captured["subject_id"] = points[0].subject_id
        captured["source_instance"] = points[0].source_instance
        return len(points)

    monkeypatch.setattr("graphyard.views.write_points", fake_write_points)

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "metric": "ha.sensor.office_temperature",
            "value": 22.1,
            "subject_type": "environment_sensor",
            "subject_id": "Office Temperature",
            "source_system": "homeassistant",
            "collector_service": "graphyard-agent",
            "collector_host": "macmini",
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert captured["subject_id"] == "office_temperature"
    assert captured["source_instance"] == "default"


@pytest.mark.django_db
def test_record_heartbeat_safe_swallows_only_lock_errors(monkeypatch):
    def fake_record_heartbeat(*args, **kwargs):  # noqa: ANN002, ANN003
        del args, kwargs
        raise OperationalError("database is locked")

    monkeypatch.setattr("graphyard.views.record_heartbeat", fake_record_heartbeat)

    from graphyard.views import _record_heartbeat_safe

    _record_heartbeat_safe("metric_ingest", status=StatusLevel.OK)


@pytest.mark.django_db
def test_record_heartbeat_safe_reraises_non_lock_errors(monkeypatch):
    def fake_record_heartbeat(*args, **kwargs):  # noqa: ANN002, ANN003
        del args, kwargs
        raise OperationalError("no such table: pipeline_heartbeat")

    monkeypatch.setattr("graphyard.views.record_heartbeat", fake_record_heartbeat)

    from graphyard.views import _record_heartbeat_safe

    with pytest.raises(OperationalError):
        _record_heartbeat_safe("metric_ingest", status=StatusLevel.OK)


@pytest.mark.django_db
def test_metrics_endpoint_swallows_registry_lock_errors(client, monkeypatch):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))
    monkeypatch.setattr("graphyard.views._record_heartbeat_safe", lambda *a, **k: None)

    def fake_touch_registry(points):  # noqa: ANN001
        del points
        raise OperationalError("database is locked")

    monkeypatch.setattr(
        "graphyard.views.touch_registry_from_points", fake_touch_registry
    )

    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "disk.used_percent",
            "value": 79.1,
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert response.json()["ingested"] == 1


@pytest.mark.django_db
def test_metrics_endpoint_accepts_after_non_lock_registry_errors(client, monkeypatch):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()

    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))
    monkeypatch.setattr("graphyard.views._record_heartbeat_safe", lambda *a, **k: None)

    def fake_touch_registry(points):  # noqa: ANN001
        del points
        raise OperationalError("no such table: subject_registry")

    monkeypatch.setattr(
        "graphyard.views.touch_registry_from_points", fake_touch_registry
    )

    client.raise_request_exception = False
    payload = [
        {
            "ts": "2026-03-04T12:00:00Z",
            "host": "macmini",
            "metric": "disk.used_percent",
            "value": 79.1,
        }
    ]

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202


@pytest.fixture
def user_client(client, django_user_model):
    user = django_user_model.objects.create_user(username="operator", password="pw")
    client.force_login(user)
    return client


@pytest.mark.django_db
def test_conditions_endpoints(user_client):
    client = user_client
    condition = ConditionDefinition.objects.create(
        name="Humidity too high",
        metric_name="ha.sensor.living_room_humidity",
        operator="gt",
        warning_threshold=65,
        critical_threshold=75,
        window_minutes=30,
        breach_minutes=10,
        status=StatusLevel.WARNING,
        last_evaluated=datetime(2026, 3, 4, 10, 0, tzinfo=UTC),
        message="humidity > 65 for 10m",
        enabled=True,
    )

    list_response = client.get(reverse("graphyard:conditions_list"))
    assert list_response.status_code == 200
    payload = list_response.json()
    assert payload["conditions"][0]["status"] == "warning"
    assert payload["conditions"][0]["message"] == "humidity > 65 for 10m"
    assert payload["summary"] == {
        "total": 1,
        "ok": 0,
        "warning": 1,
        "critical": 0,
    }

    detail_response = client.get(
        reverse("graphyard:condition_detail", kwargs={"condition_id": condition.id})
    )
    assert detail_response.status_code == 200
    detail = detail_response.json()
    assert detail["id"] == condition.id
    assert detail["config"]["metric_name"] == condition.metric_name
    assert "subject_type_filter" in detail["config"]
    assert "subject_id_filter" in detail["config"]
    assert detail["config"]["stale_after_seconds"] is None
    assert detail["config"]["alert_when_stale"] is True
    assert detail["config"]["stale_limit_seconds"] == 600
    assert detail["message"] == "humidity > 65 for 10m"
    assert "last_value" in detail


@pytest.mark.django_db
def test_conditions_endpoints_hide_details_from_anonymous_callers(client):
    condition = ConditionDefinition.objects.create(
        name="Host filesystem usage (macmini /)",
        metric_name="host.filesystem_used_ratio",
        host_filter="macmini",
        operator="gte",
        warning_threshold=0.8,
        critical_threshold=0.9,
        status=StatusLevel.CRITICAL,
        last_evaluated=datetime(2026, 3, 4, 10, 0, tzinfo=UTC),
        last_value=0.95,
        message="evaluation error: http://influx.internal:8086 refused",
        enabled=True,
    )

    payload = client.get(reverse("graphyard:conditions_list")).json()
    # Nyxmon and the ops-control seed playbook rely on these fields anonymously.
    assert payload["conditions"] == [
        {
            "id": condition.id,
            "name": "Host filesystem usage (macmini /)",
            "status": "critical",
            "last_evaluated": "2026-03-04T10:00:00+00:00",
        }
    ]
    assert payload["summary"] == {"total": 1, "ok": 0, "warning": 0, "critical": 1}

    detail_response = client.get(
        reverse("graphyard:condition_detail", kwargs={"condition_id": condition.id})
    )
    assert detail_response.status_code == 200
    assert detail_response.json() == {
        "id": condition.id,
        "name": "Host filesystem usage (macmini /)",
        "status": "critical",
        "last_evaluated": "2026-03-04T10:00:00+00:00",
    }


@pytest.mark.django_db
def test_condition_detail_exposes_staleness_allowance(user_client):
    client = user_client
    condition = ConditionDefinition.objects.create(
        name="Laptop disk",
        metric_name="host.filesystem_used_ratio",
        operator="gte",
        warning_threshold=0.8,
        stale_after_seconds=43200,
        alert_when_stale=False,
        enabled=True,
    )

    detail = client.get(
        reverse("graphyard:condition_detail", kwargs={"condition_id": condition.id})
    ).json()

    assert detail["config"]["stale_after_seconds"] == 43200
    assert detail["config"]["stale_limit_seconds"] == 43200
    assert detail["config"]["alert_when_stale"] is False


@pytest.mark.django_db
def test_conditions_endpoint_returns_empty_summary_when_no_conditions(client):
    response = client.get(reverse("graphyard:conditions_list"))
    assert response.status_code == 200
    payload = response.json()
    assert payload["conditions"] == []
    assert payload["summary"] == {
        "total": 0,
        "ok": 0,
        "warning": 0,
        "critical": 0,
    }


@pytest.mark.django_db
def test_conditions_endpoint_summary_counts_multiple_statuses(client):
    ConditionDefinition.objects.create(
        name="Condition OK",
        metric_name="host.filesystem_used_ratio",
        operator="gte",
        warning_threshold=0.8,
        critical_threshold=0.9,
        status=StatusLevel.OK,
        enabled=True,
    )
    ConditionDefinition.objects.create(
        name="Condition WARNING",
        metric_name="host.filesystem_used_ratio",
        operator="gte",
        warning_threshold=0.8,
        critical_threshold=0.9,
        status=StatusLevel.WARNING,
        enabled=True,
    )
    ConditionDefinition.objects.create(
        name="Condition CRITICAL",
        metric_name="host.filesystem_used_ratio",
        operator="gte",
        warning_threshold=0.8,
        critical_threshold=0.9,
        status=StatusLevel.CRITICAL,
        enabled=True,
    )

    response = client.get(reverse("graphyard:conditions_list"))
    assert response.status_code == 200
    payload = response.json()
    assert payload["summary"] == {
        "total": 3,
        "ok": 1,
        "warning": 1,
        "critical": 1,
    }


@pytest.mark.django_db
def test_health_endpoint_shape(client, monkeypatch):
    monkeypatch.setattr(
        "graphyard.views.influx_health",
        lambda: {"status": "pass", "message": "ready", "name": "influxdb"},
    )

    response = client.get(reverse("graphyard:health"))
    assert response.status_code == 200
    payload = response.json()

    assert payload["status"] in {"ok", "warning", "critical"}
    assert "components" in payload
    assert "database" in payload["components"]
    assert "influxdb" in payload["components"]
    assert "pipelines" in payload["components"]


def _seed_failing_health(monkeypatch):
    from graphyard.models import PipelineHeartbeat

    monkeypatch.setattr(
        "graphyard.views.influx_health",
        lambda: {
            "status": "fail",
            "message": "secret-influx-message",
            "name": "influx-a",
        },
    )
    PipelineHeartbeat.objects.create(
        name="metric_collectors",
        status=StatusLevel.WARNING,
        last_error="collector http://collector.internal:9100 failed",
        details={"failed_specs": ["internal-spec"]},
    )


@pytest.mark.django_db
def test_health_endpoint_hides_details_from_anonymous_callers(client, monkeypatch):
    _seed_failing_health(monkeypatch)

    response = client.get(reverse("graphyard:health"))
    assert response.status_code == 200
    payload = response.json()
    body = response.content.decode()

    assert payload["status"] == "warning"
    assert payload["components"]["database"] == {"status": "ok"}
    assert payload["components"]["influxdb"] == {"status": "warning"}
    pipelines = payload["components"]["pipelines"]
    assert set(pipelines) == {
        "metric_ingest",
        "metric_collectors",
        "condition_evaluator",
    }
    assert pipelines["metric_collectors"] == {
        "status": "warning",
        "last_success": None,
        "age_seconds": None,
    }
    assert set(payload["conditions"]) == {"total", "ok", "warning", "critical"}
    for leaked in (
        "secret-influx-message",
        "influx-a",
        "collector.internal",
        "internal-spec",
    ):
        assert leaked not in body


@pytest.mark.django_db
def test_health_endpoint_shows_details_to_logged_in_users(user_client, monkeypatch):
    _seed_failing_health(monkeypatch)

    payload = user_client.get(reverse("graphyard:health")).json()

    assert payload["components"]["influxdb"]["message"] == "secret-influx-message"
    assert payload["components"]["influxdb"]["name"] == "influx-a"
    collectors = payload["components"]["pipelines"]["metric_collectors"]
    assert collectors["message"] == "collector http://collector.internal:9100 failed"
    assert collectors["details"] == {"failed_specs": ["internal-spec"]}


@pytest.mark.django_db
@pytest.mark.parametrize(
    "raw_value",
    ["NaN", '"nan"', '"inf"', "-Infinity", "Infinity", '"-inf"'],
)
def test_metrics_endpoint_rejects_non_finite_values(client, monkeypatch, raw_value):
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    written: list[object] = []
    monkeypatch.setattr(
        "graphyard.views.write_points",
        lambda points: written.extend(points) or len(points),
    )
    touched: list[object] = []
    monkeypatch.setattr(
        "graphyard.views.touch_registry_from_points",
        lambda points: touched.extend(points),
    )
    captured: dict[str, object] = {}

    def fake_record_heartbeat_safe(*args, **kwargs):  # noqa: ANN002, ANN003
        del args
        captured.update(kwargs)

    monkeypatch.setattr(
        "graphyard.views._record_heartbeat_safe", fake_record_heartbeat_safe
    )

    # Python's json module accepts the bare NaN/Infinity literals, so send raw text.
    body = (
        '[{"ts": "2026-03-04T12:00:00Z", "host": "macmini", '
        f'"metric": "host.cpu_usage", "value": {raw_value}}}]'
    )
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=body,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 400
    assert "finite" in response.json()["error"]
    assert written == []
    assert touched == []
    assert captured["status"] == StatusLevel.WARNING
    assert captured["details"]["parse_rejected"] == 1
    assert captured["details"]["total_metrics"] == 1


VALID_POINT_JSON = (
    '{"ts": "2026-03-04T12:00:00Z", "host": "macmini", '
    '"metric": "host.cpu_usage", "value": 1.5}'
)
DEEPLY_NESTED_JSON = "[" * 200_000 + "]" * 200_000


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("body", "expected_status", "expected_error", "expected_total"),
    [
        (b"\xff\xfe not utf-8", 400, "Payload is not valid UTF-8", 0),
        (DEEPLY_NESTED_JSON.encode(), 400, "JSON payload is nested too deeply", 0),
        (
            f"{VALID_POINT_JSON}\n{DEEPLY_NESTED_JSON}\n".encode(),
            400,
            "JSON payload is nested too deeply",
            2,
        ),
        (b"[" + b" " * 4096 + b"]", 413, "Payload too large", 0),
    ],
    ids=["invalid-utf8", "deep-json", "deep-ndjson-line", "oversized"],
)
def test_metrics_endpoint_rejects_malformed_bodies_with_bounded_errors(
    client,
    monkeypatch,
    settings,
    caplog,
    body,
    expected_status,
    expected_error,
    expected_total,
):
    if expected_status == 413:
        settings.DATA_UPLOAD_MAX_MEMORY_SIZE = 1024
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    written: list[object] = []
    monkeypatch.setattr(
        "graphyard.views.write_points",
        lambda points: written.extend(points) or len(points),
    )
    captured: dict[str, object] = {}

    def fake_record_heartbeat_safe(*args, **kwargs):  # noqa: ANN002, ANN003
        del args
        captured.update(kwargs)

    monkeypatch.setattr(
        "graphyard.views._record_heartbeat_safe", fake_record_heartbeat_safe
    )

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=body,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == expected_status
    assert response.json() == {"error": expected_error}
    assert written == []
    assert captured["status"] == StatusLevel.WARNING
    assert captured["last_error"] == expected_error
    assert captured["details"] == {
        "category": "parse",
        "parse_rejected": 1,
        "normalization_rejected": 0,
        "rejected_count": 1,
        "total_metrics": expected_total,
    }
    assert any(
        "metrics_ingest_rejected category=parse parse_rejected=1" in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.django_db
@pytest.mark.parametrize(
    "body",
    [f"[{VALID_POINT_JSON}]", f"{VALID_POINT_JSON}\n{VALID_POINT_JSON}\n"],
    ids=["json-array", "ndjson"],
)
def test_metrics_endpoint_still_ingests_valid_bodies_below_the_size_limit(
    client, monkeypatch, settings, body
):
    settings.DATA_UPLOAD_MAX_MEMORY_SIZE = 1024
    ingest_token = IngestToken(name="collector")
    ingest_token.set_token("secret-token")
    ingest_token.save()
    written: list[object] = []
    monkeypatch.setattr(
        "graphyard.views.write_points",
        lambda points: written.extend(points) or len(points),
    )

    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=body,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer secret-token",
    )

    assert response.status_code == 202
    assert len(written) == body.count("host.cpu_usage")


@pytest.fixture(autouse=True)
def fixed_ingest_clock(monkeypatch):
    # Historical payload fixtures use this instant.
    monkeypatch.setattr(
        "graphyard.views._ingest_now", lambda: datetime(2026, 3, 4, 12, tzinfo=UTC)
    )
