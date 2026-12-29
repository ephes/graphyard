from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from graphyard import views
from graphyard.models import (
    ConditionDefinition,
    HostRegistry,
    PipelineHeartbeat,
    ServiceRegistry,
)


@pytest.fixture
def operator_client(client, django_user_model):
    django_user_model.objects.create_user(username="operator", password="operator-pass")
    client.login(username="operator", password="operator-pass")
    return client


def _condition(name: str, status: str, **fields) -> ConditionDefinition:
    return ConditionDefinition.objects.create(
        name=name, metric_name="disk_used_percent", status=status, **fields
    )


def _fresh_pipelines() -> None:
    now = timezone.now()
    for name in views.PIPELINE_NAMES:
        PipelineHeartbeat.objects.create(name=name, status="ok", last_success=now)


@pytest.mark.django_db
def test_anonymous_index_redirects_without_condition_data(client):
    _condition("disk-critical", "critical", message="disk full on macmini")

    response = client.get(reverse("graphyard:index"))

    assert response.status_code == 302
    assert response.url == "/login/?next=/"
    assert b"disk full" not in response.content


@pytest.mark.django_db
def test_conditions_sorted_by_severity_then_name(operator_client):
    _fresh_pipelines()
    _condition("a-ok", "ok")
    _condition("z-warning", "warning")
    _condition("m-critical", "critical", last_value=0.0004, message="disk at 97%")
    _condition("b-warning", "warning", last_value=1e-190)
    _condition("aa-disabled-critical", "critical", enabled=False)

    response = operator_client.get(reverse("graphyard:index"))

    assert response.status_code == 200
    names = [row["condition"].name for row in response.context["conditions"]]
    assert names == ["m-critical", "b-warning", "z-warning", "a-ok"]
    html = response.content.decode()
    assert html.index("m-critical") < html.index("b-warning") < html.index("a-ok")
    assert "aa-disabled-critical" not in html
    critical = ConditionDefinition.objects.get(name="m-critical")
    assert f'href="/v1/conditions/{critical.id}"' in html
    assert "0.0004" in html
    assert "1e-190" in html
    assert "disk at 97%" in html
    assert response.context["condition_counts"] == {
        "total": 4,
        "critical": 1,
        "warning": 2,
    }


@pytest.mark.django_db
def test_condition_age_rendered_from_last_evaluated(operator_client):
    _fresh_pipelines()
    _condition(
        "recent",
        "ok",
        last_evaluated=timezone.now() - timedelta(minutes=5, seconds=10),
    )
    _condition("never-evaluated", "warning")

    response = operator_client.get(reverse("graphyard:index"))

    ages = {row["condition"].name: row["age"] for row in response.context["conditions"]}
    assert ages == {"never-evaluated": None, "recent": "5m ago"}
    assert "never" in response.content.decode()


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (None, None),
        (-1, "in the future"),
        (0, "0s ago"),
        (59, "59s ago"),
        (60, "1m ago"),
        (3599, "59m ago"),
        (3600, "1h ago"),
        (86400 * 3 + 5, "3d ago"),
    ],
)
def test_format_age(seconds, expected):
    assert views._format_age(seconds) == expected


@pytest.mark.django_db
def test_condition_limit_keeps_most_severe(operator_client, monkeypatch):
    monkeypatch.setattr(views, "INDEX_CONDITION_LIMIT", 3)
    _fresh_pipelines()
    for name in ("a-ok", "b-ok", "c-ok"):
        _condition(name, "ok")
    _condition("y-warning", "warning")
    _condition("z-critical", "critical")

    response = operator_client.get(reverse("graphyard:index"))

    names = [row["condition"].name for row in response.context["conditions"]]
    assert names == ["z-critical", "y-warning", "a-ok"]
    assert response.context["conditions_truncated"] is True
    assert "Showing 3 of 5 enabled conditions" in response.content.decode()


@pytest.mark.django_db
def test_untruncated_list_reports_total(operator_client):
    _fresh_pipelines()
    _condition("only", "ok")

    response = operator_client.get(reverse("graphyard:index"))

    assert response.context["conditions_truncated"] is False
    assert "1 enabled condition," in response.content.decode()


@pytest.mark.django_db
def test_fresh_evaluator_shows_no_stale_banner(operator_client):
    _fresh_pipelines()
    _condition("disk", "ok")

    response = operator_client.get(reverse("graphyard:index"))

    assert response.context["conditions_maybe_stale"] is False
    assert "may be stale" not in response.content.decode()
    statuses = {p["name"]: p["status"] for p in response.context["pipelines"]}
    assert statuses == dict.fromkeys(views.PIPELINE_NAMES, "ok")


@pytest.mark.django_db
def test_stale_evaluator_marks_conditions_possibly_stale(operator_client, settings):
    _fresh_pipelines()
    PipelineHeartbeat.objects.filter(name="condition_evaluator").update(
        last_success=timezone.now()
        - timedelta(seconds=settings.HEARTBEAT_CRITICAL_SECONDS + 60)
    )
    _condition("disk", "ok")

    response = operator_client.get(reverse("graphyard:index"))

    assert response.context["evaluator_status"] == "critical"
    assert response.context["conditions_maybe_stale"] is True
    html = response.content.decode()
    assert "The condition evaluator is <strong>critical</strong>" in html
    assert "may be stale" in html


@pytest.mark.django_db
def test_missing_evaluator_heartbeat_marks_conditions_possibly_stale(operator_client):
    response = operator_client.get(reverse("graphyard:index"))

    assert response.context["evaluator_status"] == "warning"
    assert response.context["conditions_maybe_stale"] is True
    assert "No heartbeat yet" in response.content.decode()


def _index_query_count(client) -> int:
    with CaptureQueriesContext(connection) as queries:
        response = client.get(reverse("graphyard:index"))
    assert response.status_code == 200
    return len(queries)


@pytest.mark.django_db
def test_index_query_count_is_fixed(operator_client):
    _fresh_pipelines()
    host = HostRegistry.objects.create(host_id="macmini", enabled=True)
    ServiceRegistry.objects.create(service_id="graphyard", host=host, enabled=True)
    _condition("first", "warning")
    baseline = _index_query_count(operator_client)

    for index in range(10):
        _condition(f"extra-{index}", ("ok", "warning", "critical")[index % 3])
        extra_host = HostRegistry.objects.create(host_id=f"host-{index}", enabled=True)
        ServiceRegistry.objects.create(
            service_id=f"service-{index}", host=extra_host, enabled=True
        )

    assert _index_query_count(operator_client) == baseline
    # session + user, then hosts, services, condition counts, conditions,
    # heartbeats and collector results inside the read snapshot (plus its
    # savepoint pair in tests).
    assert baseline == 10


@pytest.mark.django_db
def test_wide_tables_scroll_inside_their_card(operator_client):
    host = HostRegistry.objects.create(host_id="long_" + "x" * 100)
    ServiceRegistry.objects.create(service_id="long_" + "y" * 100, host=host)
    _condition("long-" + "z" * 100, "ok", last_value=0.12345678901234567)

    html = operator_client.get(reverse("graphyard:index")).content.decode()

    assert html.count("<table>") == 4
    for before in html.split("<table>")[:-1]:
        assert (
            before.rstrip()
            .splitlines()[-1]
            .lstrip()
            .startswith('<div class="scroll" tabindex="0" role="group" aria-label=')
        )
    # Long names wrap. Without a gap, value and age read as one number.
    for name in (host.host_id, "long_" + "y" * 100):
        assert f'<td class="name">{name}</td>' in html
    assert "padding: 0.5rem 0.75rem 0.5rem 0;" in html


@pytest.mark.django_db
def test_last_seen_names_its_time_zone(operator_client):
    seen = datetime(2026, 7, 1, 6, 42, tzinfo=UTC)
    host = HostRegistry.objects.create(host_id="demo", last_seen_at=seen)
    ServiceRegistry.objects.create(service_id="demo", host=host)
    never = HostRegistry.objects.create(host_id="never")
    ServiceRegistry.objects.create(service_id="never", host=never)

    html = operator_client.get(reverse("graphyard:index")).content.decode()

    assert "<td>July 1, 2026, 6:42 a.m. UTC</td>" in html
    assert "<td>-</td>" in html
