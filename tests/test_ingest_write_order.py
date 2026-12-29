"""The ingest heartbeat follows the order of the writes, not of the bookkeeping."""

from datetime import timedelta

import pytest
from django.db import DatabaseError
from django.test import Client
from django.utils import timezone

from graphyard import services, views
from graphyard.models import IngestToken, PipelineHeartbeat, StatusLevel

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture(autouse=True)
def clear_cache():
    services._heartbeat_write_cache.clear()
    yield
    services._heartbeat_write_cache.clear()


@pytest.fixture
def post(monkeypatch):
    token = IngestToken(name="synthetic")
    token.set_token("synthetic-token")
    token.save()

    def write_points(points):
        if points[0].value < 0:
            raise RuntimeError("synthetic write failure")
        return len(points)

    monkeypatch.setattr(views, "write_points", write_points)

    def send(*, works):
        response = Client().post(
            "/v1/metrics",
            data=[
                {
                    "ts": timezone.now().isoformat(),
                    "host": "edge",
                    "metric": "load",
                    "value": 1 if works else -1,
                }
            ],
            content_type="application/json",
            HTTP_AUTHORIZATION="Bearer synthetic-token",
        )
        assert response.status_code == (202 if works else 503)

    return send


def run_before(monkeypatch, name, overlapping):
    """Run another request once, right before the first call of ``views.<name>``."""
    real = getattr(views, name)

    def gated(*args, **kwargs):
        monkeypatch.setattr(views, name, real)
        overlapping()
        return real(*args, **kwargs)

    monkeypatch.setattr(views, name, gated)


def ingest_heartbeat():
    return PipelineHeartbeat.objects.get(name="metric_ingest")


@pytest.mark.parametrize("known", [False, True])
def test_late_success_does_not_clear_a_newer_failure(monkeypatch, post, known):
    if known:
        post(works=True)
    started = timezone.now()
    failed = []

    def fail():
        post(works=False)
        failed.append(timezone.now())

    run_before(monkeypatch, "touch_registry_from_points", fail)
    post(works=True)

    heartbeat = ingest_heartbeat()
    assert heartbeat.status == StatusLevel.CRITICAL
    assert heartbeat.last_error == "synthetic write failure"
    # The earlier write did work; its time is kept, not that of the bookkeeping.
    assert started < heartbeat.last_success < heartbeat.updated_at <= failed[0]

    # The next write that works clears the failure at once.
    post(works=True)
    assert ingest_heartbeat().status == StatusLevel.OK


def test_late_bookkeeping_failure_does_not_hide_a_newer_write_failure(
    monkeypatch, post
):
    def fail_registry(points):
        post(works=False)
        raise DatabaseError("synthetic registry failure")

    monkeypatch.setattr(views, "touch_registry_from_points", fail_registry)
    post(works=True)

    assert ingest_heartbeat().status == StatusLevel.CRITICAL


@pytest.mark.parametrize("known", [False, True])
def test_late_bookkeeping_failure_does_not_replace_a_newer_success(
    monkeypatch, post, known
):
    if known:
        post(works=True)
    real = views.touch_registry_from_points

    def fail_registry(points):
        monkeypatch.setattr(views, "touch_registry_from_points", real)
        post(works=True)
        raise DatabaseError("synthetic registry failure")

    monkeypatch.setattr(views, "touch_registry_from_points", fail_registry)
    post(works=True)

    assert ingest_heartbeat().status == StatusLevel.OK


@pytest.mark.parametrize("known", [False, True])
def test_late_failure_does_not_replace_a_newer_success(monkeypatch, post, known):
    if known:
        # The newer success then only repeats the known state and is throttled.
        post(works=True)
    run_before(monkeypatch, "record_heartbeat", lambda: post(works=True))
    post(works=False)

    assert ingest_heartbeat().status == StatusLevel.OK

    # A failure after that success counts again.
    post(works=False)
    assert ingest_heartbeat().status == StatusLevel.CRITICAL


def test_a_timestamp_from_the_future_does_not_block_updates(post):
    PipelineHeartbeat.objects.create(name="metric_ingest", status=StatusLevel.OK)
    PipelineHeartbeat.objects.update(updated_at=timezone.now() + timedelta(days=1))

    post(works=False)

    assert ingest_heartbeat().status == StatusLevel.CRITICAL
