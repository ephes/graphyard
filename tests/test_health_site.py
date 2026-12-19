"""Only synthetic exports and CSV responses, even with live credentials in the environment."""

import json
import re
from unittest.mock import Mock

import httpx
import pytest
from django.test import Client

from graphyard.health_auto_export import _decode_points
from graphyard.health_site import data


@pytest.fixture(autouse=True)
def site(settings, monkeypatch):
    for key, value in {
        "SECRET_KEY": "test-key",
        "DATABASE": ":memory:",
        "ORG": "example",
        "HOST": "testserver",
        "ACCOUNTS": json.dumps({"alice": {"bucket": "private", "token": "fixture"}}),
    }.items():
        monkeypatch.setenv("HEALTH_" + key, value)
    from graphyard.health_site import settings as isolated

    for key in (
        "ROOT_URLCONF",
        "MIDDLEWARE",
        "TEMPLATES",
        "LOGIN_URL",
        "LOGIN_REDIRECT_URL",
        "LOGOUT_REDIRECT_URL",
        "SECURE_PROXY_SSL_HEADER",
        "CSRF_COOKIE_NAME",
        "CSRF_COOKIE_DOMAIN",
        "CSRF_COOKIE_SECURE",
        "CSRF_COOKIE_HTTPONLY",
        "CSRF_FAILURE_VIEW",
        "SESSION_COOKIE_NAME",
        "SESSION_COOKIE_DOMAIN",
        "SESSION_COOKIE_SECURE",
        "HEALTH_ACCOUNTS",
        "HEALTH_ORG",
        "TIME_ZONE",
    ):
        setattr(settings, key, getattr(isolated, key))
    assert isolated.DATABASES["default"]["NAME"] == ":memory:"
    assert "graphyard" not in isolated.INSTALLED_APPS
    transport = Mock(side_effect=AssertionError("unexpected query"))
    monkeypatch.setattr(data.httpx, "post", transport)
    return transport


@pytest.fixture
def signed_in(client, django_user_model):
    client.force_login(django_user_model.objects.create_user(username="alice"))
    return client


HOST = "gesundheit.home.xn--wersdrfer-47a.de"
LOGIN = "/login/?next=/"


@pytest.fixture
def browser(settings):
    settings.ALLOWED_HOSTS = [HOST]
    settings.AUTHENTICATION_BACKENDS = ["django.contrib.auth.backends.ModelBackend"]
    return Client(
        enforce_csrf_checks=True,
        HTTP_HOST=HOST,
        HTTP_X_FORWARDED_PROTO="https",
        HTTP_ORIGIN=f"https://{HOST}",
        HTTP_REFERER=f"https://{HOST}{LOGIN}",
    )


def login_fields(response):
    match = re.search(rb'name="csrfmiddlewaretoken" value="([^"]+)"', response.content)
    assert match
    return {
        "csrfmiddlewaretoken": match[1].decode(),
        "username": "synthetic-unknown",
        "password": "synthetic-invalid",
        "next": "/",
    }


@pytest.mark.django_db
def test_login_through_https_proxy(browser, site):
    page = browser.get(LOGIN)
    cookie = page.cookies["__Host-health-csrf"]
    assert cookie["secure"] and cookie["httponly"] and not cookie["domain"]
    assert cookie["path"] == "/" and cookie["samesite"] == "Lax"
    assert page["Referrer-Policy"] == "same-origin"
    response = browser.post(LOGIN, login_fields(page))
    assert response.status_code == 200 and response.context["form"].non_field_errors()
    site.assert_not_called()


@pytest.mark.django_db
@pytest.mark.parametrize("missing", [False, True])
def test_rejected_login_offers_a_clean_retry(browser, missing, site):
    fields = login_fields(browser.get(LOGIN))
    browser.cookies.clear()
    if not missing:
        browser.get(LOGIN)  # Another tab obtained a new cookie.
    rejected = browser.post(LOGIN, fields)
    assert rejected.status_code == 403 and "no-store" in rejected["Cache-Control"]
    assert not rejected.context["form"].is_bound
    assert b"synthetic-" not in rejected.content
    assert (
        b"Sicherheitscookie fehlt" if missing else b"abgelaufen"
    ) in rejected.content
    retry = browser.post(LOGIN, login_fields(rejected))
    assert retry.status_code == 200 and retry.context["form"].non_field_errors()
    site.assert_not_called()


@pytest.mark.django_db
@pytest.mark.parametrize("origin", ["null", "https://foreign.example"])
def test_login_rejects_bad_origin_without_echo(browser, origin, site):
    fields = login_fields(browser.get(LOGIN))
    rejected = browser.post(LOGIN, fields, HTTP_ORIGIN=origin)
    assert rejected.status_code == 403 and b"Herkunft" in rejected.content
    assert b"foreign.example" not in rejected.content
    assert b"synthetic-" not in rejected.content
    assert b'<a href="/login/">' in rejected.content
    assert b'name="password"' not in rejected.content
    site.assert_not_called()


@pytest.mark.django_db
def test_login_retry_keeps_training_destination_only(browser, django_user_model, site):
    login = "/login/?next=/training/"
    fields = login_fields(browser.get(login))
    fields["next"] = "https://foreign.example/"
    browser.cookies.clear()
    retry = browser.post(login, fields)
    assert b'name="next" value="/training/"' in retry.content
    assert b"foreign.example" not in retry.content
    origin_error = browser.post(login, fields, HTTP_ORIGIN="null")
    assert b'href="/login/?next=/training/"' in origin_error.content
    external = browser.post(
        "/login/?next=https://foreign.example/", fields, HTTP_ORIGIN="null"
    )
    assert b"foreign.example" not in external.content
    assert b'href="/login/"' in external.content
    django_user_model.objects.create_user(username="alice", password="fixture")
    valid = dict(
        login_fields(retry),
        username="alice",
        password="fixture",
        next=retry.context["next"],
    )
    assert browser.post(login, valid).url == "/training/"
    site.assert_not_called()


@pytest.mark.django_db
def test_login_is_separate(client, django_user_model):
    django_user_model.objects.create_user(username="alice", password="fixture")
    assert client.get("/login/").status_code == 200
    assert client.get("/v1/health").status_code == 404
    response = client.post("/login/", {"username": "alice", "password": "fixture"})
    assert response.url == "/"
    cookie = response.cookies["__Host-health"]
    assert cookie["secure"] and cookie["httponly"] and not cookie["domain"]
    assert client.post("/logout/").url == "/login/"


@pytest.mark.django_db
@pytest.mark.parametrize("path", ["/", "/training/"])
def test_access_closed(client, django_user_model, site, path):
    assert client.get(path).url == "/login/?next=" + path
    client.force_login(django_user_model.objects.create_user(username="unknown"))
    assert client.get(path, {"user": "alice"}).status_code == 403
    site.assert_not_called()


def response(csv):
    return httpx.Response(
        200, text=csv, request=httpx.Request("POST", "http://example.test")
    )


@pytest.mark.django_db
def test_weight_merges_all_samples(signed_in, site):
    site.side_effect = None
    site.return_value = response(
        ",result,table,_time,_value,sample_id\r\n"
        ",,0,2024-01-01T10:00:00Z,55.25,a\r\n"
        ",,0,2024-01-01T10:00:00Z,56,b\r\n"
        ",,0,2024-01-02T10:00:00Z,56,c\r\n"
    )
    result = signed_in.get("/?bucket=other&person=bob&token=foreign")
    assert result.status_code == 200 and "no-store" in result["Cache-Control"]
    assert result.content.count(b"<circle") == 3 and b"<table" in result.content
    options = site.call_args.kwargs
    assert options["headers"]["Authorization"] == "Token fixture"
    flux = options["json"]["query"]
    for expected in (
        'from(bucket: "private")',
        'r._field == "qty"',
        'r.units == "kg"',
        'r.metric == "weight_body_mass"',
        "group(columns: [])",
    ):
        assert expected in flux
    assert "other" not in flux and "bob" not in flux
    assert data.weight_context([{"_time": "2022-01-01T00:00:00Z", "_value": "1"}])[
        "points"
    ] == [("320.00", "100.00")]


@pytest.mark.django_db
def test_repeat_upload_and_berlin_iso_year(signed_in, site):
    # Repeated points replace the same (series, timestamp) in Influx. Pivot
    # returns one row per workout_id and start, even with two fields.
    workouts = [
        {"id": key, "name": name, "start": start, "end": start, "duration": 65}
        for key, name, start in [
            ("a", "Walk", "2024-12-29T22:59:59Z"),
            ("b", "Walk", "2024-12-29T23:00:00Z"),
            ("c", "Walk", "2024-12-29T23:00:00Z"),
            ("d", "<Run>", "2024-12-29T23:00:00Z"),
        ]
    ]
    payload = json.dumps({"data": {"workouts": workouts}}).encode()
    points = {}
    for _ in range(2):
        for point, workout in zip(_decode_points(payload), workouts, strict=True):
            line = point.to_line_protocol()
            points[line.split(" ")[0], line.rsplit(" ", 1)[1]] = workout
    assert len(points) == 4
    site.side_effect = None
    site.return_value = response(
        ",result,table,_time,workout_id,name,duration\n"
        + "".join(
            f",,0,{w['start']},{w['id']},{w['name']},{w['duration']}\n"
            for w in points.values()
        )
    )
    result = signed_in.get("/training/")
    assert result.status_code == 200
    assert result.context["weeks"] == [
        ((2025, 1, "Walk"), 2),
        ((2025, 1, "<Run>"), 1),
        ((2024, 52, "Walk"), 1),
    ]
    assert b"0:01:05" in result.content and b"&lt;Run&gt;" in result.content
    flux = site.call_args.kwargs["json"]["query"]
    assert 'pivot(rowKey: ["_time", "workout_id"]' in flux and "exists r.name" in flux
    assert data.local("2026-07-05T22:00:00Z").weekday() == 0


@pytest.mark.django_db
def test_private_error_and_empty_results(signed_in, site, caplog):
    site.side_effect = [response(""), response("_time,_value\nprivate-marker,1\n")]
    assert signed_in.get("/").status_code == 200
    result = signed_in.get("/")
    assert result.status_code == 503
    assert (
        b"private-marker" not in result.content and "private-marker" not in caplog.text
    )


@pytest.mark.django_db
@pytest.mark.parametrize("flag", ["is_staff", "is_superuser"])
def test_mapping_does_not_grant_privileged_accounts_access(
    client, django_user_model, site, flag
):
    client.force_login(
        django_user_model.objects.create_user(username="alice", **{flag: True})
    )
    assert client.get("/").status_code == 403
    site.assert_not_called()
