from __future__ import annotations

import json

from graphyard.admin import MetricCollectionSpecAdminForm
from graphyard.models import MetricCollectionSpec, MetricCollectionSpecType


def test_metric_collection_spec_admin_form_masks_secret_values(db):
    spec = MetricCollectionSpec.objects.create(
        name="ha spec",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={
            "base_url": "https://ha.local",
            "access_token": "super-secret-token",
            "entity_id": "sensor.office_humidity",
        },
    )

    form = MetricCollectionSpecAdminForm(instance=spec)

    assert form.initial["config"]["access_token"] == "********"


def test_metric_collection_spec_admin_form_preserves_masked_secret_on_clean(db):
    spec = MetricCollectionSpec.objects.create(
        name="ha spec keep secret",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={
            "base_url": "https://ha.local",
            "access_token": "super-secret-token",
            "entity_id": "sensor.office_humidity",
        },
    )

    form = MetricCollectionSpecAdminForm(instance=spec)
    form.cleaned_data = {
        "config": {
            "base_url": "https://ha.changed.local",
            "access_token": "********",
            "entity_id": "sensor.office_humidity",
        }
    }

    cleaned = form.clean_config()

    assert cleaned["access_token"] == "super-secret-token"
    assert cleaned["base_url"] == "https://ha.changed.local"


def test_metric_collection_spec_admin_form_rejects_string_boolean(db):
    form = MetricCollectionSpecAdminForm(
        data={
            "name": "probe with string bool",
            "enabled": True,
            "spec_type": MetricCollectionSpecType.HTTP_PAGE_PROBE,
            "interval_seconds": 60,
            "next_run_time": 0,
            "config": '{"url": "https://example.test/", "subject_id": "x", '
            '"verify_tls": "false"}',
            "last_status": "warning",
            "last_error": "",
        }
    )

    assert not form.is_valid()
    assert "verify_tls" in str(form.errors["config"])


SYNTHETIC_SECRET = "synthetic-secret-value-4711"


def _view_only_staff(django_user_model):
    from django.contrib.auth.models import Permission

    user = django_user_model.objects.create_user(
        username="view-only-staff", password="synthetic", is_staff=True
    )
    user.user_permissions.add(
        Permission.objects.get(
            codename="view_metriccollectionspec",
            content_type__app_label="graphyard",
        )
    )
    return user


def test_view_only_staff_change_page_shows_redacted_config(client, django_user_model):
    spec = MetricCollectionSpec.objects.create(
        name="ha spec view only",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={
            "base_url": "https://ha.local",
            "access_token": SYNTHETIC_SECRET,
            "entity_id": "sensor.office_humidity",
        },
    )
    client.force_login(_view_only_staff(django_user_model))

    response = client.get(f"/admin/graphyard/metriccollectionspec/{spec.pk}/change/")

    assert response.status_code == 200
    body = response.content.decode()
    assert SYNTHETIC_SECRET not in body
    assert "********" in body
    assert "sensor.office_humidity" in body
    assert 'name="config"' not in body


def test_superuser_change_page_keeps_masked_editable_config(client, django_user_model):
    spec = MetricCollectionSpec.objects.create(
        name="ha spec superuser",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={"base_url": "https://ha.local", "access_token": SYNTHETIC_SECRET},
    )
    client.force_login(
        django_user_model.objects.create_superuser(
            username="synthetic-admin", password="synthetic"
        )
    )

    response = client.get(f"/admin/graphyard/metriccollectionspec/{spec.pk}/change/")

    assert response.status_code == 200
    body = response.content.decode()
    assert 'name="config"' in body
    assert "Leave masked values unchanged" in body
    assert SYNTHETIC_SECRET not in body


def test_view_only_config_display_fails_closed_for_non_object_config(db):
    from django.contrib import admin

    spec = MetricCollectionSpec.objects.create(
        name="list config", config=[{"access_token": SYNTHETIC_SECRET}]
    )
    model_admin = admin.site._registry[MetricCollectionSpec]

    assert model_admin.config_redacted(spec) == "********"


def test_view_only_page_has_one_config_row_and_survives_lone_surrogates(
    client, django_user_model
):
    spec = MetricCollectionSpec.objects.create(
        name="ha spec surrogate",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={"entity_id": "sensor.\ud800", "access_token": SYNTHETIC_SECRET},
    )
    client.force_login(_view_only_staff(django_user_model))

    response = client.get(f"/admin/graphyard/metriccollectionspec/{spec.pk}/change/")

    assert response.status_code == 200
    body = response.content.decode()
    assert body.count("field-config_redacted") == 1
    assert SYNTHETIC_SECRET not in body


def test_falsy_but_present_secrets_are_masked(db):
    spec = MetricCollectionSpec.objects.create(
        name="falsy secret",
        spec_type=MetricCollectionSpecType.HOME_ASSISTANT_SENSOR,
        config={"basic_password": 0, "token": False, "password": "", "api_key": None},
    )

    form = MetricCollectionSpecAdminForm(instance=spec)

    assert form.initial["config"] == {
        "basic_password": "********",
        "token": "********",
        "password": "",
        "api_key": None,
    }


def test_view_only_config_masks_url_values_whole(db):
    from django.contrib import admin

    spec = MetricCollectionSpec.objects.create(
        name="probe with url credentials",
        spec_type=MetricCollectionSpecType.HTTP_PAGE_PROBE,
        config={
            "url": f"https://probe:{SYNTHETIC_SECRET}@example.test/health",
            "nested": [
                {"base_url": f"http://u:pa/{SYNTHETIC_SECRET}@ha.test"},
                {"base_url": f"\u00a0HTTPS://ha.test/?k={SYNTHETIC_SECRET}= "},
                {"base_url": f"https:ha.test/{SYNTHETIC_SECRET}"},
                {"other": f"ftp://{SYNTHETIC_SECRET}@x"},
            ],
            "subject_id": "plain_value",
            "device_mac": "aa:bb:cc:dd:ee:ff",
        },
    )
    model_admin = admin.site._registry[MetricCollectionSpec]

    shown = json.loads(model_admin.config_redacted(spec))

    assert SYNTHETIC_SECRET not in json.dumps(shown)
    assert shown["url"] == "********"
    assert shown["nested"] == [
        {"base_url": "********"},
        {"base_url": "********"},
        {"base_url": "********"},
        {"other": "********"},
    ]
    assert shown["subject_id"] == "plain_value"
    assert shown["device_mac"] == "aa:bb:cc:dd:ee:ff"
