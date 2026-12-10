from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from io import StringIO
from threading import Barrier

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import IntegrityError, connection, connections, router
from django.db.models.query import QuerySet
from django.test.utils import CaptureQueriesContext

from graphyard.models import ComparisonOperator, ConditionDefinition, SubjectType


@pytest.mark.django_db(
    transaction=True, databases=["default", "secondary", "spec_writer"]
)
@pytest.mark.parametrize("existing", [False, True])
def test_seed_uses_only_the_routed_writer(monkeypatch, existing):
    class SplitRouter:
        def db_for_read(self, model, **hints):
            return "secondary" if model is ConditionDefinition else None

        def db_for_write(self, model, **hints):
            return "spec_writer" if model is ConditionDefinition else None

    for alias in ("default", "secondary"):
        ConditionDefinition.objects.using(alias).create(
            name="fixture", metric_name=f"{alias}.metric"
        )
    writer = ConditionDefinition.objects.using("spec_writer")
    if existing:
        writer.create(name="fixture", metric_name="writer.metric", message="keep")
    monkeypatch.setattr(router, "routers", [SplitRouter()])

    output = StringIO()
    with ExitStack() as stack:
        untouched = [
            stack.enter_context(CaptureQueriesContext(connections[alias]))
            for alias in ("default", "secondary")
        ]
        writer_queries = stack.enter_context(
            CaptureQueriesContext(connections["spec_writer"])
        )
        call_command(
            "seed_disk_usage_condition", host="fixture", name="fixture", stdout=output
        )

    assert all(len(queries) == 0 for queries in untouched)
    assert writer_queries[0]["sql"].startswith("BEGIN")
    assert writer_queries[-1]["sql"] == "COMMIT"
    condition = writer.get(name="fixture")
    assert condition.metric_name == "host.filesystem_used_ratio"
    assert condition.message == ("keep" if existing else "")
    assert output.getvalue().startswith("Updated" if existing else "Created")


@pytest.mark.django_db
@pytest.mark.parametrize("unrelated_error", [False, True])
def test_seed_reconciles_only_the_name_collision(monkeypatch, unrelated_error):
    winner = ConditionDefinition.objects.create(
        name="fixture", metric_name="winner.metric", message="keep"
    )
    original_first = QuerySet.first
    missed = False

    def miss_initial_lookup(rows):
        nonlocal missed
        if rows.model is ConditionDefinition and not missed:
            missed = True
            return None
        return original_first(rows)

    monkeypatch.setattr(QuerySet, "first", miss_initial_lookup)
    output = StringIO()
    if unrelated_error:
        original_save = ConditionDefinition.save

        def fail_save(self, *args, **kwargs):
            if self._state.adding:
                raise IntegrityError("unrelated integrity failure")
            return original_save(self, *args, **kwargs)

        monkeypatch.setattr(ConditionDefinition, "save", fail_save)
        with pytest.raises(CommandError, match="unrelated integrity failure"):
            call_command(
                "seed_disk_usage_condition",
                host="fixture",
                name="fixture",
                stdout=output,
            )
        assert output.getvalue() == ""
        winner.refresh_from_db()
        assert winner.metric_name == "winner.metric"
    else:
        call_command(
            "seed_disk_usage_condition", host="fixture", name="fixture", stdout=output
        )
        assert output.getvalue().startswith("Updated condition")
        winner.refresh_from_db()
        assert winner.metric_name == "host.filesystem_used_ratio"
        assert winner.message == "keep"
    assert ConditionDefinition.objects.count() == 1


@pytest.mark.django_db(transaction=True)
def test_concurrent_first_disk_seed_on_postgres(monkeypatch):
    if connection.vendor != "postgresql":
        pytest.skip("requires PostgreSQL row locking")

    both_missing = Barrier(2, timeout=10)
    original_first = QuerySet.first

    def synchronize_empty_reads(rows):
        row = original_first(rows)
        if rows.model is ConditionDefinition and row is None:
            both_missing.wait()
        return row

    monkeypatch.setattr(QuerySet, "first", synchronize_empty_reads)

    def seed():
        output = StringIO()
        try:
            call_command(
                "seed_disk_usage_condition",
                host="fixture",
                name="fixture",
                stdout=output,
            )
            return output.getvalue()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = [executor.submit(seed) for _ in range(2)]
        first_lines = sorted(
            outcome.result(timeout=20).splitlines()[0] for outcome in outcomes
        )

    assert first_lines == ["Created condition", "Updated condition"]
    condition = ConditionDefinition.objects.get()
    assert condition.name == "fixture"
    assert condition.metric_name == "host.filesystem_used_ratio"


@pytest.mark.django_db
def test_seed_disk_usage_condition_creates_default_host_mountpoint_condition():
    call_command("seed_disk_usage_condition", "--host", "macmini")

    condition = ConditionDefinition.objects.get()
    assert condition.name == "Host filesystem usage (macmini /)"
    assert condition.metric_name == "host.filesystem_used_ratio"
    assert condition.host_filter == "macmini"
    assert condition.subject_type_filter == SubjectType.HOST
    assert condition.subject_id_filter == "macmini"
    assert condition.tags_filter == {"mountpoint": "/"}
    assert condition.operator == ComparisonOperator.GTE
    assert condition.warning_threshold == 0.80
    assert condition.critical_threshold == 0.90
    assert condition.window_minutes == 30
    assert condition.breach_minutes == 5
    assert condition.enabled is True


@pytest.mark.django_db
def test_seed_disk_usage_condition_updates_existing_condition():
    condition = ConditionDefinition.objects.create(
        name="Root filesystem usage",
        enabled=False,
        metric_name="legacy.metric",
        host_filter="old",
        subject_type_filter="",
        subject_id_filter="",
        service_filter="legacy",
        tags_filter={},
        operator=ComparisonOperator.GT,
        warning_threshold=0.70,
        critical_threshold=0.85,
        window_minutes=15,
        breach_minutes=3,
    )

    call_command(
        "seed_disk_usage_condition",
        "--name",
        "Root filesystem usage",
        "--host",
        "macmini",
        "--mountpoint",
        "/",
        "--warning-threshold",
        "0.81",
        "--critical-threshold",
        "0.91",
    )

    condition.refresh_from_db()
    assert condition.metric_name == "host.filesystem_used_ratio"
    assert condition.host_filter == "macmini"
    assert condition.subject_type_filter == SubjectType.HOST
    assert condition.subject_id_filter == "macmini"
    assert condition.service_filter == ""
    assert condition.tags_filter == {"mountpoint": "/"}
    assert condition.operator == ComparisonOperator.GTE
    assert condition.warning_threshold == 0.81
    assert condition.critical_threshold == 0.91
    assert condition.enabled is True


@pytest.mark.django_db
def test_seed_disk_usage_condition_allows_host_only_scope_without_mountpoint():
    call_command(
        "seed_disk_usage_condition",
        "--host",
        "macmini",
        "--no-mountpoint-filter",
    )

    condition = ConditionDefinition.objects.get()
    assert condition.name == "Host filesystem usage (macmini *)"
    assert condition.tags_filter == {}


@pytest.mark.parametrize("extra_args", [[], ["--dry-run"]])
def test_seed_disk_usage_condition_rejects_invalid_thresholds(extra_args):
    with pytest.raises(CommandError, match="warning-threshold must be between 0 and 1"):
        call_command(
            "seed_disk_usage_condition",
            "--host",
            "macmini",
            *extra_args,
            "--warning-threshold",
            "1.2",
        )

    with pytest.raises(
        CommandError,
        match="--warning-threshold must be less than or equal to --critical-threshold",
    ):
        call_command(
            "seed_disk_usage_condition",
            "--host",
            "macmini",
            *extra_args,
            "--warning-threshold",
            "0.95",
            "--critical-threshold",
            "0.90",
        )


def test_seed_disk_usage_condition_rejects_invalid_window_and_breach():
    with pytest.raises(CommandError, match="--window-minutes must be greater than 0"):
        call_command(
            "seed_disk_usage_condition",
            "--host",
            "macmini",
            "--window-minutes",
            "0",
        )

    with pytest.raises(CommandError, match="--breach-minutes must be greater than 0"):
        call_command(
            "seed_disk_usage_condition",
            "--host",
            "macmini",
            "--breach-minutes",
            "0",
        )


@pytest.mark.django_db
def test_seed_disk_usage_condition_different_scope_creates_new_condition():
    call_command("seed_disk_usage_condition", "--host", "macmini", "--mountpoint", "/")
    call_command(
        "seed_disk_usage_condition",
        "--host",
        "macmini",
        "--mountpoint",
        "/data",
    )

    conditions = list(ConditionDefinition.objects.all())
    assert len(conditions) == 2
    mountpoints = {item.tags_filter.get("mountpoint") for item in conditions}
    assert mountpoints == {"/", "/data"}


@pytest.mark.django_db
def test_seed_disk_usage_condition_defaults_keep_global_staleness():
    call_command("seed_disk_usage_condition", "--host", "macmini")

    condition = ConditionDefinition.objects.get()
    assert condition.stale_after_seconds is None
    assert condition.alert_when_stale is True


@pytest.mark.django_db
def test_seed_disk_usage_condition_round_trips_staleness_flags():
    call_command(
        "seed_disk_usage_condition",
        "--host",
        "atlas",
        "--stale-after-seconds",
        "43200",
        "--intermittent",
    )
    condition = ConditionDefinition.objects.get()
    assert condition.stale_after_seconds == 43200
    assert condition.alert_when_stale is False

    # Re-seeding without the flags restores the defaults, like every other field.
    call_command("seed_disk_usage_condition", "--host", "atlas")
    condition.refresh_from_db()
    assert condition.stale_after_seconds is None
    assert condition.alert_when_stale is True


@pytest.mark.django_db
@pytest.mark.parametrize("value", ["0", "-5"])
def test_seed_disk_usage_condition_rejects_non_positive_stale_allowance(value):
    with pytest.raises(CommandError, match="--stale-after-seconds"):
        call_command(
            "seed_disk_usage_condition",
            "--host",
            "atlas",
            "--stale-after-seconds",
            value,
        )
    assert not ConditionDefinition.objects.exists()


@pytest.mark.django_db
@pytest.mark.parametrize("field", ["warning_threshold", "critical_threshold"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("existing", [False, True])
def test_seed_rejects_nonfinite_threshold_without_changes(field, value, existing):
    if existing:
        call_command("seed_disk_usage_condition", host="fixture", name="fixture")
    before = list(ConditionDefinition.objects.values())
    with pytest.raises(CommandError):
        call_command(
            "seed_disk_usage_condition",
            host="fixture",
            name="fixture",
            **{field: value},
        )
    assert list(ConditionDefinition.objects.values()) == before


@pytest.mark.django_db
@pytest.mark.parametrize("operator", ["gt", "gte", "lt", "lte"])
def test_seed_threshold_order_and_warning_interval(operator, monkeypatch):
    from datetime import UTC, datetime, timedelta

    from graphyard import influx
    from graphyard.models import StatusLevel
    from graphyard.services import evaluate_condition

    warning, critical, sample = (
        (0.8, 0.9, 0.85) if operator in ("gt", "gte") else (0.2, 0.1, 0.15)
    )
    call_command(
        "seed_disk_usage_condition",
        host="fixture",
        operator=operator,
        warning_threshold=warning,
        critical_threshold=critical,
    )
    condition = ConditionDefinition.objects.get()
    now = datetime.now(UTC)
    samples = [
        influx.MetricSample(
            ts=now - timedelta(minutes=i),
            value=sample,
            host="fixture",
            metric=condition.metric_name,
            service="",
            tags={"mountpoint": "/"},
        )
        for i in range(6)
    ]
    monkeypatch.setattr(
        "graphyard.services.influx.query_condition_window", lambda *a, **k: samples
    )
    assert evaluate_condition(condition, now=now).status == StatusLevel.WARNING
    before = list(ConditionDefinition.objects.values())
    with pytest.raises(CommandError, match="warning-threshold"):
        call_command(
            "seed_disk_usage_condition",
            host="fixture",
            operator=operator,
            warning_threshold=critical,
            critical_threshold=warning,
        )
    assert list(ConditionDefinition.objects.values()) == before


@pytest.mark.django_db
@pytest.mark.parametrize("existing", [False, True])
def test_seed_validates_host_before_persistence(existing):
    if existing:
        call_command("seed_disk_usage_condition", host="fixture", name="fixture")
    before = list(ConditionDefinition.objects.values())
    with pytest.raises(CommandError, match="128"):
        call_command("seed_disk_usage_condition", host="x" * 129, name="fixture")
    assert list(ConditionDefinition.objects.values()) == before


@pytest.mark.django_db
@pytest.mark.parametrize("existing", [False, True])
def test_seed_rolls_back_save_failure(existing, monkeypatch):
    from django.db import DatabaseError

    if existing:
        call_command("seed_disk_usage_condition", host="fixture", name="fixture")
    before = list(ConditionDefinition.objects.values())
    original_save = ConditionDefinition.save
    saves = []

    def failing_save(self, *args, **kwargs):
        original_save(self, *args, **kwargs)
        saves.append(self.pk)
        raise DatabaseError("injected save failure")

    monkeypatch.setattr(ConditionDefinition, "save", failing_save)
    with pytest.raises(CommandError, match="injected save failure"):
        call_command("seed_disk_usage_condition", host="changed", name="fixture")
    assert saves
    assert list(ConditionDefinition.objects.values()) == before


@pytest.mark.django_db(databases=["spec_writer"])
@pytest.mark.parametrize("state", ["new", "changed", "identical"])
def test_dry_run_reads_writer_and_reports_only_planned_changes(state, monkeypatch):
    class SplitRouter:
        def db_for_write(self, model, **hints):
            return "spec_writer"

        def db_for_read(self, model, **hints):
            return "secondary"

    monkeypatch.setattr(router, "routers", [SplitRouter()])
    command = "seed_disk_usage_condition"
    options = {"host": "fixture", "mountpoint": "/data", "warning_threshold": 0.85}
    if state != "new":
        call_command(command, **options)
    if state == "changed":
        ConditionDefinition.objects.using("spec_writer").update(
            enabled=False, tags_filter={"mountpoint": "/"}, warning_threshold=0.8
        )

    output = StringIO()
    with CaptureQueriesContext(connections["spec_writer"]) as queries:
        call_command(command, "--dry-run", **options, stdout=output)

    assert len(queries) == 1
    assert queries[0]["sql"].startswith("SELECT")
    expected = [f'Dry run: {state} condition "Host filesystem usage (fixture /data)"']
    if state == "changed":
        expected.extend(
            [
                "enabled: false -> true",
                'tags_filter: {"mountpoint": "/"} -> {"mountpoint": "/data"}',
                "warning_threshold: 0.8 -> 0.85",
            ]
        )
    assert output.getvalue().splitlines() == expected
