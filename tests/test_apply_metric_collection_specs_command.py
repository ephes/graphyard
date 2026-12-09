from __future__ import annotations

import io
import json

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError

from graphyard.models import MetricCollectionSpec, MetricCollectionSpecType


def _write_specs_file(tmp_path, payload: object) -> str:
    path = tmp_path / "metric-collection-specs.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return str(path)


@pytest.mark.django_db
def test_apply_metric_collection_specs_creates_specs_from_root_object(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        {
            "metric_collection_specs": [
                {
                    "name": "Home Assistant Environment Scan",
                    "enabled": True,
                    "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                    "interval_seconds": 60,
                    "config": {
                        "base_url": "http://macmini.local:10020",
                        "access_token": "token",
                        "host_id": "homeassistant",
                        "service_id": "homeassistant",
                    },
                }
            ]
        },
    )

    stdout = io.StringIO()
    call_command("apply_metric_collection_specs", "--file", spec_file, stdout=stdout)

    spec = MetricCollectionSpec.objects.get(name="Home Assistant Environment Scan")
    assert spec.enabled is True
    assert spec.spec_type == MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN
    assert spec.interval_seconds == 60
    assert spec.config["base_url"] == "http://macmini.local:10020"
    assert "created=1" in stdout.getvalue()
    assert "updated=0" in stdout.getvalue()


@pytest.mark.django_db
def test_apply_metric_collection_specs_accepts_unifi_device_traffic_spec(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "UniFi USW Uplink Traffic",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.UNIFI_DEVICE_TRAFFIC,
                "interval_seconds": 60,
                "config": {
                    "base_url": "https://127.0.0.1:8443",
                    "username": "homeassistant",
                    "password": "secret",
                    "site_id": "default",
                    "device_name": "USW Pro XG 8 PoE",
                    "subject_id": "usw_pro_xg_8_poe",
                },
            }
        ],
    )

    call_command("apply_metric_collection_specs", "--file", spec_file)

    spec = MetricCollectionSpec.objects.get(name="UniFi USW Uplink Traffic")
    assert spec.spec_type == MetricCollectionSpecType.UNIFI_DEVICE_TRAFFIC
    assert spec.config["device_name"] == "USW Pro XG 8 PoE"


@pytest.mark.django_db
def test_apply_metric_collection_specs_accepts_http_page_probe_spec(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Wersdoerfer Blog Page Probe",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_PAGE_PROBE,
                "interval_seconds": 300,
                "config": {
                    "url": "https://wersdoerfer.de/blogs/ephes_blog/",
                    "subject_id": "wersdoerfer_blog",
                    "collector_host": "macmini",
                },
            }
        ],
    )

    call_command("apply_metric_collection_specs", "--file", spec_file)

    spec = MetricCollectionSpec.objects.get(name="Wersdoerfer Blog Page Probe")
    assert spec.spec_type == MetricCollectionSpecType.HTTP_PAGE_PROBE
    assert spec.interval_seconds == 300
    assert spec.config["subject_id"] == "wersdoerfer_blog"


@pytest.mark.django_db
def test_apply_metric_collection_specs_is_idempotent_for_matching_state(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Home Assistant Environment Scan",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                "interval_seconds": 60,
                "config": {
                    "base_url": "http://macmini.local:10020",
                    "access_token": "token",
                },
            }
        ],
    )

    call_command("apply_metric_collection_specs", "--file", spec_file)

    stdout = io.StringIO()
    call_command("apply_metric_collection_specs", "--file", spec_file, stdout=stdout)

    spec = MetricCollectionSpec.objects.get(name="Home Assistant Environment Scan")
    assert spec.interval_seconds == 60
    assert "created=0" in stdout.getvalue()
    assert "updated=0" in stdout.getvalue()
    assert "unchanged=1" in stdout.getvalue()


@pytest.mark.django_db
def test_apply_metric_collection_specs_updates_existing_spec_and_resets_next_run_time(
    tmp_path,
):
    spec = MetricCollectionSpec.objects.create(
        name="Home Assistant Environment Scan",
        enabled=False,
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        interval_seconds=300,
        next_run_time=123456789,
        config={
            "base_url": "http://old.local:10020",
            "access_token": "old-token",
            "entity_id": "sensor.office_temperature",
        },
    )

    spec_file = _write_specs_file(
        tmp_path,
        {
            "metric_collection_specs": [
                {
                    "name": "Home Assistant Environment Scan",
                    "enabled": True,
                    "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                    "interval_seconds": 60,
                    "config": {
                        "base_url": "http://macmini.local:10020",
                        "access_token": "new-token",
                        "host_id": "homeassistant",
                    },
                }
            ]
        },
    )

    stdout = io.StringIO()
    call_command("apply_metric_collection_specs", "--file", spec_file, stdout=stdout)

    spec.refresh_from_db()
    assert spec.enabled is True
    assert spec.spec_type == MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN
    assert spec.interval_seconds == 60
    assert spec.next_run_time == 0
    assert spec.config == {
        "base_url": "http://macmini.local:10020",
        "access_token": "new-token",
        "host_id": "homeassistant",
    }
    assert "created=0" in stdout.getvalue()
    assert "updated=1" in stdout.getvalue()


def test_apply_metric_collection_specs_rejects_invalid_spec_file_shape(tmp_path):
    spec_file = _write_specs_file(
        tmp_path, {"metric_collection_specs": {"bad": "shape"}}
    )

    with pytest.raises(CommandError, match="metric_collection_specs"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


def test_apply_metric_collection_specs_rejects_missing_file(tmp_path):
    missing_file = tmp_path / "missing.json"

    with pytest.raises(CommandError, match="Spec file not found"):
        call_command("apply_metric_collection_specs", "--file", str(missing_file))


def test_apply_metric_collection_specs_rejects_invalid_spec_type(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Broken Spec",
                "enabled": True,
                "spec_type": "nope",
                "interval_seconds": 60,
                "config": {},
            }
        ],
    )

    with pytest.raises(CommandError, match="invalid spec_type"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


@pytest.mark.parametrize("interval_seconds", [0, -1, True])
def test_apply_metric_collection_specs_rejects_invalid_interval_seconds(
    tmp_path, interval_seconds
):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Broken Interval Spec",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                "interval_seconds": interval_seconds,
                "config": {},
            }
        ],
    )

    with pytest.raises(CommandError, match="invalid interval_seconds"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


def test_apply_metric_collection_specs_rejects_non_dict_config(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Broken Config Spec",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                "interval_seconds": 60,
                "config": ["not", "a", "dict"],
            }
        ],
    )

    with pytest.raises(CommandError, match="invalid config"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


def test_apply_metric_collection_specs_rejects_duplicate_names(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Duplicate Spec",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                "interval_seconds": 60,
                "config": {},
            },
            {
                "name": " Duplicate Spec ",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                "interval_seconds": 60,
                "config": {},
            },
        ],
    )

    with pytest.raises(CommandError, match="duplicated"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


@pytest.mark.django_db
def test_apply_metric_collection_specs_does_not_delete_omitted_specs_without_prune(
    tmp_path,
):
    kept_spec = MetricCollectionSpec.objects.create(
        name="Home Assistant Environment Scan",
        enabled=True,
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
        interval_seconds=60,
        config={"base_url": "http://macmini.local:10020", "access_token": "token"},
    )
    omitted_spec = MetricCollectionSpec.objects.create(
        name="Ad Hoc HTTP Metric",
        enabled=True,
        spec_type=MetricCollectionSpecType.HTTP_JSON_METRIC,
        interval_seconds=60,
        config={"url": "https://example.invalid/metrics"},
    )

    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": kept_spec.name,
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                "interval_seconds": 60,
                "config": {
                    "base_url": "http://macmini.local:10020",
                    "access_token": "token",
                },
            }
        ],
    )

    stdout = io.StringIO()
    call_command("apply_metric_collection_specs", "--file", spec_file, stdout=stdout)

    assert MetricCollectionSpec.objects.filter(name=kept_spec.name).exists()
    assert MetricCollectionSpec.objects.filter(name=omitted_spec.name).exists()
    assert "deleted=0" in stdout.getvalue()


@pytest.mark.django_db
def test_apply_metric_collection_specs_prune_deletes_omitted_specs(tmp_path):
    kept_spec = MetricCollectionSpec.objects.create(
        name="Home Assistant Environment Scan",
        enabled=True,
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
        interval_seconds=60,
        config={"base_url": "http://macmini.local:10020", "access_token": "token"},
    )
    omitted_spec = MetricCollectionSpec.objects.create(
        name="Ad Hoc HTTP Metric",
        enabled=True,
        spec_type=MetricCollectionSpecType.HTTP_JSON_METRIC,
        interval_seconds=60,
        config={"url": "https://example.invalid/metrics"},
    )

    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": kept_spec.name,
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                "interval_seconds": 60,
                "config": {
                    "base_url": "http://macmini.local:10020",
                    "access_token": "token",
                },
            }
        ],
    )

    stdout = io.StringIO()
    call_command(
        "apply_metric_collection_specs",
        "--file",
        spec_file,
        "--prune",
        stdout=stdout,
    )

    assert MetricCollectionSpec.objects.filter(name=kept_spec.name).exists()
    assert not MetricCollectionSpec.objects.filter(name=omitted_spec.name).exists()
    assert "deleted Ad Hoc HTTP Metric" in stdout.getvalue()
    assert "deleted=1" in stdout.getvalue()


@pytest.mark.django_db
def test_apply_metric_collection_specs_prune_keeps_present_specs(tmp_path):
    kept_spec = MetricCollectionSpec.objects.create(
        name="Home Assistant Environment Scan",
        enabled=False,
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
        interval_seconds=300,
        config={"base_url": "http://old.local:10020", "access_token": "old-token"},
    )

    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": kept_spec.name,
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN,
                "interval_seconds": 60,
                "config": {
                    "base_url": "http://macmini.local:10020",
                    "access_token": "new-token",
                },
            }
        ],
    )

    stdout = io.StringIO()
    call_command(
        "apply_metric_collection_specs",
        "--file",
        spec_file,
        "--prune",
        stdout=stdout,
    )

    kept_spec.refresh_from_db()
    assert kept_spec.enabled is True
    assert kept_spec.interval_seconds == 60
    assert kept_spec.config == {
        "base_url": "http://macmini.local:10020",
        "access_token": "new-token",
    }
    assert "updated Home Assistant Environment Scan" in stdout.getvalue()
    assert "deleted=0" in stdout.getvalue()


def test_apply_metric_collection_specs_prune_rejects_empty_desired_set(tmp_path):
    spec_file = _write_specs_file(tmp_path, [])

    with pytest.raises(CommandError, match="empty desired spec set"):
        call_command("apply_metric_collection_specs", "--file", spec_file, "--prune")


@pytest.mark.django_db
def test_apply_metric_collection_specs_rejects_malformed_timeout(tmp_path):
    spec_file = _write_specs_file(
        tmp_path,
        {
            "metric_collection_specs": [
                {
                    "name": "bad timeout",
                    "enabled": True,
                    "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                    "interval_seconds": 60,
                    "config": {
                        "url": "https://example.test/metrics",
                        "metric_path": "$.value",
                        "metric_name": "service.example_value",
                        "request_timeout_seconds": "5s",
                    },
                }
            ]
        },
    )

    with pytest.raises(CommandError, match="request_timeout_seconds"):
        call_command("apply_metric_collection_specs", "--file", spec_file)
    assert not MetricCollectionSpec.objects.filter(name="bad timeout").exists()


@pytest.mark.django_db
def test_apply_metric_collection_specs_rejects_unchanged_legacy_malformed_spec(
    tmp_path,
):
    config = {
        "url": "https://example.test/metrics",
        "metric_path": "$.value",
        "metric_name": "service.example_value",
        "verify_tls": "false",
    }
    # Saved without validation, as rows created before validation existed were.
    MetricCollectionSpec.objects.create(
        name="legacy",
        enabled=True,
        spec_type=MetricCollectionSpecType.HTTP_JSON_METRIC,
        interval_seconds=60,
        config=config,
    )
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "legacy",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_JSON_METRIC,
                "interval_seconds": 60,
                "config": config,
            }
        ],
    )

    with pytest.raises(CommandError, match="verify_tls"):
        call_command("apply_metric_collection_specs", "--file", spec_file)


@pytest.mark.django_db
@pytest.mark.parametrize("failure", ["utf8", "directory", "permission"])
def test_spec_file_read_errors_leave_rows_unchanged(tmp_path, monkeypatch, failure):
    import os

    spec = MetricCollectionSpec.objects.create(
        name="keep",
        spec_type=MetricCollectionSpecType.HTTP_PAGE_PROBE,
        config={"url": "https://example.test/"},
        next_run_time=123,
    )
    before = list(MetricCollectionSpec.objects.values())
    path = tmp_path / "specs.json"
    if failure == "utf8":
        path.write_bytes(b"\xff")
        detail = "UTF-8"
    elif failure == "directory":
        path.mkdir()
        detail = "directory"
    else:
        path.write_text("[]", encoding="utf-8")
        calls = []

        def denied(source, *args, **kwargs):
            assert source == path
            calls.append(source)
            raise PermissionError("private detail\n" + "x" * 10000)

        monkeypatch.setattr(os, "open", denied)
        detail = "permission denied"
    with pytest.raises(CommandError) as excinfo:
        call_command("apply_metric_collection_specs", "--file", str(path), "--prune")
    message = str(excinfo.value)
    assert str(path) in message
    assert detail in message
    assert "private detail" not in message
    assert len(message) < len(str(path)) + 120
    if failure == "permission":
        assert calls == [path]
    assert list(MetricCollectionSpec.objects.values()) == before
    assert MetricCollectionSpec.objects.get(pk=spec.pk).next_run_time == 123


@pytest.mark.django_db
def test_apply_metric_collection_specs_accepts_the_limit_under_a_999_bind_limit(
    tmp_path,
):
    import sqlite3

    from django.db import connection

    from graphyard.management.commands import apply_metric_collection_specs as command

    if connection.vendor != "sqlite":
        pytest.skip("SQLite bind limit")
    connection.ensure_connection()
    raw = connection.connection
    previous = raw.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
    try:
        specs = [
            {
                "name": f"Synthetic Probe {index:04d}",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_PAGE_PROBE,
                "interval_seconds": 300,
                "config": {
                    "url": f"https://example.org/{index}",
                    "subject_id": f"synthetic_{index}",
                    "collector_host": "macmini",
                },
            }
            for index in range(command.MAX_SPEC_FILE_SPECS)
        ]
        spec_file = _write_specs_file(tmp_path, specs)
        call_command(
            "apply_metric_collection_specs", "--file", spec_file, stdout=io.StringIO()
        )
        stdout = io.StringIO()
        call_command(
            "apply_metric_collection_specs", "--file", spec_file, stdout=stdout
        )
    finally:
        raw.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, previous)
    assert MetricCollectionSpec.objects.count() == command.MAX_SPEC_FILE_SPECS
    assert f"unchanged={command.MAX_SPEC_FILE_SPECS}" in stdout.getvalue()


@pytest.mark.django_db
def test_apply_metric_collection_specs_without_prune_leaves_other_rows_unread(
    tmp_path, monkeypatch
):
    MetricCollectionSpec.objects.create(
        name="Unrelated Spec",
        spec_type=MetricCollectionSpecType.HTTP_PAGE_PROBE,
        config={},
    )
    loaded: list[str] = []
    original_from_db = MetricCollectionSpec.from_db.__func__

    def recording_from_db(cls, db, field_names, values):
        instance = original_from_db(cls, db, field_names, values)
        loaded.append(instance.name)
        return instance

    monkeypatch.setattr(MetricCollectionSpec, "from_db", classmethod(recording_from_db))
    spec_file = _write_specs_file(
        tmp_path,
        [
            {
                "name": "Requested Probe",
                "enabled": True,
                "spec_type": MetricCollectionSpecType.HTTP_PAGE_PROBE,
                "interval_seconds": 300,
                "config": {
                    "url": "https://example.org/",
                    "subject_id": "requested",
                    "collector_host": "macmini",
                },
            }
        ],
    )
    stdout = io.StringIO()
    call_command("apply_metric_collection_specs", "--file", spec_file, stdout=stdout)

    assert "created=1" in stdout.getvalue()
    assert "Unrelated Spec" not in loaded
    assert MetricCollectionSpec.objects.filter(name="Unrelated Spec").exists()
