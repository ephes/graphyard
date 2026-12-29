"""Registry writes per ingest request stay bounded by distinct rows, not points.

Regression for bound-token ingest issuing one ``UPDATE service_registry`` per
point, each its own SQLite commit, which made a 50-point batch take seconds.
"""

from collections import Counter
from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from graphyard import services
from graphyard.models import (
    HostRegistry,
    IngestToken,
    ServiceRegistry,
    SubjectRegistry,
)

pytestmark = pytest.mark.django_db

REGISTRY_TABLES = ("subject_registry", "host_registry", "service_registry")
SERVICES = [f"svc{idx}" for idx in range(5)]


@pytest.fixture(autouse=True)
def writes(monkeypatch):
    monkeypatch.setattr("graphyard.views.write_points", lambda points: len(points))
    monkeypatch.setattr("graphyard.views._record_heartbeat_safe", lambda *a, **k: None)


@pytest.fixture
def registry_sql(monkeypatch):
    """Record registry SQL and the registry transaction each write ran in."""
    state = {"depth": 0, "transactions": 0}
    log: list[dict[str, object]] = []
    real_atomic = services.transaction.atomic

    @contextmanager
    def atomic(*args, **kwargs):
        with real_atomic(*args, **kwargs):
            if state["depth"] == 0:
                state["transactions"] += 1
            state["depth"] += 1
            try:
                yield
            finally:
                state["depth"] -= 1

    monkeypatch.setattr(services, "transaction", SimpleNamespace(atomic=atomic))

    def wrapper(execute, sql, params, many, context):
        if any(f'"{table}"' in sql for table in REGISTRY_TABLES):
            verb = sql.lstrip().split(" ", 1)[0].upper()
            log.append(
                {
                    "verb": verb,
                    "sql": sql,
                    "txn": state["transactions"] if state["depth"] else None,
                }
            )
        return execute(sql, params, many, context)

    with connection.execute_wrapper(wrapper):
        yield log


def writes_in(log):
    return [entry for entry in log if entry["verb"] in {"INSERT", "UPDATE", "DELETE"}]


def make_token(binding):
    row = IngestToken(name="producer", bound_subject_id=binding)
    row.set_token("batching-test-credential")
    row.save()
    return row


def batch(size=50):
    now = timezone.now().isoformat()
    return [
        {
            "ts": now,
            "host": "edge",
            "metric": f"m{idx}",
            "value": idx,
            "service": SERVICES[idx % len(SERVICES)],
        }
        for idx in range(size)
    ]


def post(client, payload):
    return client.post(
        reverse("graphyard:metrics_ingest"),
        data=payload,
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer batching-test-credential",
    )


def age_registry(delta):
    for model in (SubjectRegistry, HostRegistry, ServiceRegistry):
        model.objects.update(last_seen_at=timezone.now() - delta)


@pytest.mark.parametrize("binding", ["edge", None])
def test_fifty_point_batch_writes_each_registry_row_once(client, registry_sql, binding):
    make_token(binding)

    assert post(client, batch()).status_code == 202
    first = writes_in(registry_sql)
    # One subject, one host, five services: one INSERT each, no UPDATEs.
    assert [entry["verb"] for entry in first] == ["INSERT"] * 7
    assert {entry["txn"] for entry in first} == {1}
    assert ServiceRegistry.objects.filter(host__host_id="edge").count() == 5

    registry_sql.clear()
    assert post(client, batch()).status_code == 202
    # Steady state: reads only, no write lock. The bound path's ownership
    # check adds one read in the view.
    assert writes_in(registry_sql) == []
    assert len(registry_sql) == (4 if binding else 3)


def test_ingest_checks_and_folds_each_point_once(client, monkeypatch):
    make_token("")
    checked = []
    real_check = services.influx._validate_point_text
    monkeypatch.setattr(
        services.influx,
        "_validate_point_text",
        lambda item: checked.append(item.metric) or real_check(item),
    )
    # The real writer and registry, only the transport is replaced.
    monkeypatch.setattr("graphyard.views.write_points", services.influx.write_points)
    lines = []
    monkeypatch.setattr(services.influx, "_write_batch", lines.extend)

    payload = batch(5)
    assert post(client, payload).status_code == 202
    assert len(lines) == 5
    assert len(checked) == 5
    assert SubjectRegistry.objects.exists()


@pytest.mark.parametrize("binding", ["edge", None])
def test_stale_last_seen_refresh_is_one_update_per_table(client, registry_sql, binding):
    make_token(binding)
    assert post(client, batch()).status_code == 202
    age_registry(timedelta(minutes=5))
    old = timezone.now() - timedelta(minutes=4)

    registry_sql.clear()
    assert post(client, batch()).status_code == 202
    refresh = writes_in(registry_sql)
    assert [entry["verb"] for entry in refresh] == ["UPDATE"] * 3
    assert len({entry["txn"] for entry in refresh}) == 1
    assert None not in {entry["txn"] for entry in refresh}
    for model in (SubjectRegistry, HostRegistry, ServiceRegistry):
        assert not model.objects.filter(last_seen_at__lt=old).exists()


def test_recent_last_seen_is_not_rewritten(client, registry_sql):
    make_token("edge")
    assert post(client, batch()).status_code == 202
    age_registry(services.REGISTRY_LAST_SEEN_UPDATE_INTERVAL / 2)
    before = list(ServiceRegistry.objects.values_list("pk", "last_seen_at"))

    registry_sql.clear()
    assert post(client, batch()).status_code == 202
    assert writes_in(registry_sql) == []
    assert list(ServiceRegistry.objects.values_list("pk", "last_seen_at")) == before


def test_bound_stale_refresh_skips_service_taken_after_validation(client, monkeypatch):
    make_token("edge")
    victim = HostRegistry.objects.create(host_id="victim")
    old = timezone.now() - timedelta(days=1)
    service = ServiceRegistry.objects.create(service_id="mail", last_seen_at=old)

    def write(points):
        ServiceRegistry.objects.filter(pk=service.pk).update(host=victim)
        return len(points)

    monkeypatch.setattr("graphyard.views.write_points", write)
    # Non-host subject without a registered collector host: no re-parent
    # target, so only the throttled last_seen refresh would run.
    payload = [
        {
            "ts": timezone.now().isoformat(),
            "host": None,
            "subject_type": "service",
            "subject_id": "edge",
            "collector_host": "edge",
            "metric": "m",
            "value": 1,
            "service": "mail",
        }
    ]
    assert post(client, payload).status_code == 202
    service.refresh_from_db()
    assert service.host == victim
    assert service.last_seen_at == old


def test_batch_keeps_last_source_system_and_reparents_to_last_host():
    make_token(None)
    other = HostRegistry.objects.create(host_id="other")
    ServiceRegistry.objects.create(service_id="mail", host=other)
    now = timezone.now()
    points = [
        services.influx.MetricPoint(
            ts=now,
            metric="m",
            value=1.0,
            subject_type="host",
            subject_id=host,
            collector_service="vector",
            collector_host=host,
            host=host,
            source_system=source,
            service="mail",
        )
        for host, source in [("other", "a"), ("edge", "b"), ("edge", "c")]
    ]

    services.touch_registry_from_points(points)

    assert ServiceRegistry.objects.get(service_id="mail").host.host_id == "edge"
    edge = SubjectRegistry.objects.get(subject_type="host", subject_id="edge")
    assert edge.source_system == "c"
    assert SubjectRegistry.objects.get(subject_id="other").source_system == "a"


def sensor_point(service, collector):
    return services.influx.MetricPoint(
        ts=timezone.now(),
        metric="m",
        value=1.0,
        subject_type="environment_sensor",
        subject_id="office",
        source_system="homeassistant",
        collector_service="graphyard-agent",
        collector_host=collector,
        service=service,
    )


def host_point(host, service=None):
    return services.influx.MetricPoint(
        ts=timezone.now(),
        metric="m",
        value=1.0,
        subject_type="host",
        subject_id=host,
        source_system="vector",
        collector_service="vector",
        collector_host=host,
        host=host,
        service=service,
    )


@pytest.mark.parametrize("query_param_limit", [999, 4, 2])
def test_registry_reads_hydrate_only_normalized_subject_pairs(
    monkeypatch, query_param_limit
):
    types = ("host", "environment_sensor", "service")
    ids = ("edge", "office", "mail")
    wanted = set(zip(types, ids, strict=True))
    SubjectRegistry.objects.bulk_create(
        [
            SubjectRegistry(
                subject_type=kind, subject_id=subject_id, source_system="old"
            )
            for kind in types
            for subject_id in ids
        ]
    )
    hydrated = []
    original_from_db = SubjectRegistry.from_db

    def from_db(cls, db, field_names, values):
        row = original_from_db(db, field_names, values)
        hydrated.append((row.subject_type, row.subject_id))
        return row

    monkeypatch.setattr(SubjectRegistry, "from_db", classmethod(from_db))
    monkeypatch.setattr(
        type(connection.features), "max_query_params", query_param_limit
    )
    with CaptureQueriesContext(connection) as queries:
        services.touch_registry_from_points(
            [
                replace(host_point("edge"), subject_id=" Edge "),
                sensor_point(None, "edge"),
                replace(
                    sensor_point(None, "edge"),
                    subject_type="service",
                    subject_id="mail",
                ),
            ]
        )

    # Every wanted row is loaded once in preflight and once under the write lock.
    assert Counter(hydrated) == Counter({key: 2 for key in wanted})
    subject_selects = [
        query["sql"]
        for query in queries.captured_queries
        if query["sql"].startswith("SELECT")
        and 'FROM "subject_registry"' in query["sql"]
    ]
    # Small limits less one bind per type still leave one pair per query.
    assert len(subject_selects) == (2 if query_param_limit == 999 else 6)
    sources = {
        (kind, subject_id): source
        for kind, subject_id, source in SubjectRegistry.objects.values_list(
            "subject_type", "subject_id", "source_system"
        )
    }
    assert {key for key, source in sources.items() if source != "old"} == wanted


@pytest.mark.parametrize(
    "order,expected",
    [
        # The collector host is registered only by a later point: no re-parent.
        ("collector_first", "other"),
        # Registered by an earlier point: the collector point re-parents.
        ("host_first", "edge"),
    ],
)
def test_collector_host_resolves_at_its_position_in_the_batch(order, expected):
    other = HostRegistry.objects.create(host_id="other")
    ServiceRegistry.objects.create(service_id="mail", host=other)
    collector, host = sensor_point("mail", "edge"), host_point("edge")
    points = [collector, host] if order == "collector_first" else [host, collector]

    services.touch_registry_from_points(points)

    assert ServiceRegistry.objects.get(service_id="mail").host.host_id == expected


def test_new_service_from_unknown_collector_host_has_no_host():
    services.touch_registry_from_points(
        [sensor_point("mail", "edge"), host_point("edge")]
    )
    assert ServiceRegistry.objects.get(service_id="mail").host is None


@pytest.mark.parametrize(
    "repeat_edge, expected_host", [(False, "other"), (True, "edge")]
)
def test_service_candidates_keep_only_last_positions_and_eligible_fallback(
    repeat_edge, expected_host
):
    HostRegistry.objects.create(host_id="other")
    edge = sensor_point("mail", "edge")
    unknown = sensor_point("mail", "unknown")
    points = [edge, sensor_point("mail", "other"), host_point("edge")]
    if repeat_edge:
        points.append(edge)
    points.extend([unknown] * 1000)

    batch = services._collect_registry_batch(points)
    assert len(batch.service_hosts["mail"]) == 3

    services.touch_registry_from_points(points)

    assert ServiceRegistry.objects.get(service_id="mail").host.host_id == expected_host
