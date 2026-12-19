"""Only synthetic exports and CSV responses, even with live credentials in the environment."""

import csv
import io
import json
import re
from contextlib import nullcontext
from datetime import date, datetime, timedelta
from unittest.mock import Mock

import httpx
import pytest
from django.test import Client

from graphyard.health_auto_export import _decode_points
from graphyard.health_site import dashboard, data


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
    monkeypatch.setattr(data.httpx, "stream", transport)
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
@pytest.mark.parametrize("path", ["/", "/gewicht/", "/training/"])
def test_access_closed(client, django_user_model, site, path):
    assert client.get(path).url == "/login/?next=" + path
    client.force_login(django_user_model.objects.create_user(username="unknown"))
    assert client.get(path, {"user": "alice"}).status_code == 403
    site.assert_not_called()


def response(csv):
    return nullcontext(
        httpx.Response(
            200, text=csv, request=httpx.Request("POST", "http://example.test")
        )
    )


@pytest.mark.django_db
def test_weight_merges_all_samples(signed_in, site):
    site.side_effect = None
    site.return_value = response(
        ",result,table,_time,_value,metric,sample_id\r\n"
        ",,0,2024-01-01T10:00:00Z,55.25,weight_body_mass,a\r\n"
        ",,0,2024-01-01T10:00:00Z,56,weight_body_mass,b\r\n"
        ",,0,2024-01-02T10:00:00Z,56,weight_body_mass,c\r\n"
    )
    result = signed_in.get(
        "/gewicht/?from=2024-01-01&to=2024-01-02&bucket=other&person=bob&token=foreign"
    )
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
    assert b"55,2 kg" in result.content and b"55.25" not in result.content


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
    result = signed_in.get("/training/?from=2024-12-29&to=2025-01-03")
    assert result.status_code == 200
    labels = [dot["label"] for dot in result.context["training"]["volume"][0]["dots"]]
    assert labels == ["KW 52/2024 · Anzahl 1", "KW 01/2025 · Anzahl 3"]
    assert result.context["training"]["count"] == 4
    assert "speed_plot" not in result.context["training"]
    assert b"Keine Strecke" in result.content
    assert b"0:01:05" in result.content and b"&lt;Run&gt;" in result.content
    flux = site.call_args.kwargs["json"]["query"]
    assert 'pivot(rowKey: ["_time", "workout_id"]' in flux and "exists r.name" in flux
    assert data.local("2026-07-05T22:00:00Z").weekday() == 0


@pytest.mark.django_db
def test_private_error_and_empty_results(signed_in, site, caplog):
    site.side_effect = [
        response(""),
        response(""),
        response("_time,_value\nprivate-marker,1\n"),
    ]
    assert signed_in.get("/").status_code == 200
    result = signed_in.get("/gewicht/")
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


def weight(day, kg):
    return (data.local(f"2024-01-{day:02}T00:10:00Z"), kg)


def test_range_uses_calendar_days_and_leap_years():
    today = date(2024, 2, 29)
    for key, days in [("30", 30), ("90", 90), ("1y", 366), ("5y", 1827)]:
        assert dashboard.period({"range": key}, today, today).days == days
    assert (
        dashboard.period({"range": "all"}, date(2012, 1, 1), today).start.year == 2012
    )
    for params in (
        {"range": "other"},
        {"from": "2024-01-01"},
        {"from": "2024-01-01", "to": "2023-12-31"},
        {"from": "1970-01-01", "to": "2025-01-01"},
    ):
        with pytest.raises(ValueError):
            dashboard.period(params, today, today)


def test_weight_calendar_window_uses_prior_days_and_resets_after_gap():
    rows = [
        weight(1, 111),
        weight(2, 70),
        weight(8, 72),
        weight(8, 76),
        weight(9, 74),
        weight(17, 77),
        weight(18, 79),
    ]
    window = dashboard.Period(date(2024, 1, 8), date(2024, 1, 18), "custom")
    result = dashboard.measurement_context(rows, window, "kg")
    assert result["latest"] == "79,0"
    assert result["trend"] == "78,0"
    assert result["change"] == "+6,0" and result["weekly"] == "+4,2"
    assert len(result["plot"]["paths"]) == 2
    assert len(result["plot"]["dots"]) == 5
    assert all(not label.endswith(",") for _, label in result["plot"]["ticks"])
    assert result["low"] == "72,0" and result["high"] == "79,0"
    assert dashboard.measurement_context([], window, "kg") == {}


def test_weight_aggregation_and_one_day():
    start = date(2012, 1, 1)
    rows = [
        (data.local(f"{start + timedelta(days=i)}T09:00:00Z"), 68.12345)
        for i in range(4300)
        if not 2000 <= i < 2015
    ]
    for days, step in [(401, 7), (4300, 30)]:
        result = dashboard.measurement_context(
            rows, dashboard.Period(start, start + timedelta(days=days - 1), "all"), "kg"
        )
        assert result["step"] == step
        assert len(result["plot"]["dots"]) <= days // step + 2
        assert len(result["plot"]["paths"]) == (1 if days == 401 else 2)
        assert result["low"] == result["high"] == "68,1"
    one = dashboard.measurement_context(
        rows, dashboard.Period(start, start, "custom"), "kg"
    )
    assert one["change"] is None and one["weekly"] is None
    assert one["plot"]["dots"][0]["x"] == "50.000"
    assert len(one["plot"]["ticks"]) >= 2


def workout(day, seconds, qty, unit="km", name="Running"):
    body = json.dumps(
        {"distance": {"qty": qty, "units": unit}, "route": "private-route"}
    )
    return {
        "_time": f"2024-03-{day:02}T09:00:00Z",
        "name": name,
        "duration": str(seconds),
        "record_chunks": "2",
        "record_0": body[:20],
        "record_1": body[20:],
        "record_2": "stale",
    }


def test_distance_units_missing_bad_and_replaced_chunks():
    assert data.distance_km(workout(1, 600, 1, "mi")) == pytest.approx(1.609344)
    assert data.distance_km(workout(1, 600, 1300, "m")) == 1.3
    for row in [
        {},
        workout(1, 600, 1, "unknown"),
        workout(1, 600, True),
        workout(1, 600, -1),
        workout(1, 600, None),
        dict(workout(1, 600, 5), record_chunks="1"),
    ]:
        assert data.distance_km(row) is None


def test_speed_uses_matching_totals_only_and_no_mixed_sports():
    rows = [
        workout(28, 3600, 12),
        workout(21, 3600, 0),
        workout(11, 60, 1),
        workout(10, 3540, 9),
        workout(9, 1800, None),
        workout(8, 3600, 30, name="Cycling"),
    ]
    window = dashboard.Period(date(2024, 3, 1), date(2024, 3, 31), "custom")
    rows = [dashboard.Workout.from_row(row) for row in rows]
    assert "speed_plot" not in dashboard.workout_context(rows, window, "")
    result = dashboard.workout_context(rows, window, dashboard.sport_key("Running"))
    assert result["count"] == 5 and result["covered"] == 3
    assert result["before"] == "10,0" and result["after"] == "12,0"
    assert result["delta"] == "+2,0" and result["speed"] == "11,0"
    assert result["km"] == "22,0" and result["duration"] == "3 h 30 min"
    assert "12,0 km/h" in result["best"]
    assert len(result["speed_plot"]["paths"]) == 1
    assert "Trend 11,0 km/h" in result["speed_plot"]["dots"][-1]["label"]
    assert len(result["volume"]) == 3
    assert len(result["volume"][0]["dots"]) == 5
    assert result["volume"][0]["dots"][0]["height"] == "0.000"


def test_duration_rounds_after_summing_and_sports_keep_original_keys():
    rows = [
        dashboard.Workout.from_row(workout(1, seconds, None, name=name))
        for seconds, name in [
            (18 * 3600 + 19, "Traditional Strength Training"),
            (1218, "Custom"),
        ]
    ]
    window = dashboard.Period(date(2024, 3, 1), date(2024, 3, 1), "custom")
    result = dashboard.workout_context(rows, window, "")
    assert result["duration"] == "18 h 21 min"
    assert result["volume"][1]["dots"][0]["label"].endswith("18 h 21 min")
    assert result["sports"] == [
        (dashboard.sport_key("Custom"), "Custom", 1),
        (dashboard.sport_key("Traditional Strength Training"), "Krafttraining", 1),
    ]
    assert dashboard.total_duration(3570) == "1 h 0 min"


def test_month_and_dst_boundaries():
    rows = [
        dict(workout(1, 3600, 7), _time=t)
        for t in ("2024-03-31T21:59:59Z", "2024-03-31T22:00:00Z")
    ]
    window = dashboard.Period(date(2024, 3, 1), date(2025, 4, 30), "custom")
    result = dashboard.workout_context(
        [dashboard.Workout.from_row(row) for row in rows], window, ""
    )
    assert result["monthly"] and len(result["volume"][0]["dots"]) == 14
    assert [dot["label"] for dot in result["volume"][0]["dots"][:2]] == [
        "03/2024 · Anzahl 1",
        "04/2024 · Anzahl 1",
    ]
    assert result["delta"] is None
    assert data.local("2024-10-27T01:00:00Z").hour == 2


def workout_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=rows[0])
    writer.writeheader()
    writer.writerows(rows)
    return response(out.getvalue())


@pytest.mark.django_db
def test_overview_and_filtered_details_use_account_only(signed_in, site):
    rows = [
        workout(28, 3600, 12),
        workout(10, 3600, 9),
        workout(8, 3600, 30, name="Cycling"),
    ]
    site.side_effect = [
        response(
            "_time,_value,metric\n2024-03-01T10:00:00Z,77.111111,weight_body_mass\n"
        ),
        workout_csv(rows),
        workout_csv(rows),
        response(""),
    ]
    params = {"from": "2024-03-01", "to": "2024-03-31", "bucket": "foreign"}
    overview = signed_in.get("/", params)
    assert overview.status_code == 200 and overview.content.count(b'class="plot"') == 2
    assert b"/gewicht/?" in overview.content and b"77,1 kg" in overview.content
    assert b"Laufen" in overview.content and b"Radfahren" in overview.content
    assert b"3 h 0 min " in overview.content and b"3 h 0 min h" not in overview.content
    training = signed_in.get(
        "/training/", dict(params, sport=dashboard.sport_key("Running"))
    )
    assert training.status_code == 200 and b"+3,0" in training.content
    assert (
        b"private-route" not in training.content
        and b"private-route" not in overview.content
    )
    assert "Laufen · Geschwindigkeit" in training.content.decode()
    assert b">Laufen</td>" in training.content and b"Running" not in training.content
    assert b"2 h 0 min</div>" in training.content
    assert training.content.count(b'class="plot"') == 4
    assert signed_in.get("/gewicht/", {"from": "?"}).status_code == 400
    for call in site.call_args_list:
        assert 'from(bucket: "private")' in call.kwargs["json"]["query"]
        assert "foreign" not in call.kwargs["json"]["query"]


def test_fractional_ticks():
    rows = [weight(1, 70), weight(2, 70.8)]
    window = dashboard.Period(date(2024, 1, 1), date(2024, 1, 2), "custom")
    result = dashboard.measurement_context(rows, window, "kg")
    assert all(not label.endswith(",") for _, label in result["plot"]["ticks"])


@pytest.mark.django_db
def test_pagination_preserves_selection(signed_in, site):
    site.side_effect = [
        response(
            "_time,_value,metric\n"
            + "2024-01-02T10:00:00Z,64.748232,weight_body_mass\n" * 32
        )
    ]
    result = signed_in.get("/gewicht/?from=2024-01-01&to=2024-01-02&page=2")
    assert result.status_code == 200 and len(result.context["details"]) == 2
    assert b"from=2024-01-01&amp;to=2024-01-02&amp;page=1" in result.content
    assert b"64.748232" not in result.content


@pytest.mark.django_db
def test_flux_window_is_local_and_bounded_before_download(signed_in, site):
    site.side_effect = [response(""), response("")]
    params = {"from": "2024-03-31", "to": "2024-03-31"}
    assert signed_in.get("/", params).status_code == 200
    weight, training = [c.kwargs["json"]["query"] for c in site.call_args_list]
    # 23-hour Berlin day, plus six calendar days of weight history only.
    assert "range(start: 1711321200, stop: 1711922400)" in weight
    assert "range(start: 1711839600, stop: 1711922400)" in training
    assert (
        signed_in.get("/training/", {"from": "invalid", "to": "2024-03-31"}).status_code
        == 400
    )
    assert site.call_count == 2


def test_workout_query_streams_before_reading_next_record(site):
    def chunks():
        yield b"_time,name,duration\n2024-01-01T10:00:00Z,Run,60\n"
        raise AssertionError("downloaded past the requested row")

    site.side_effect = None
    site.return_value = nullcontext(
        httpx.Response(
            200, content=chunks(), request=httpx.Request("POST", "http://example.test")
        )
    )
    rows = data.query(
        {"bucket": "synthetic", "token": "fake"},
        data.WORKOUTS,
        date(2024, 1, 1),
        date(2024, 1, 1),
    )
    assert next(rows)["name"] == "Run"


def test_partial_edge_weeks_use_bar_centres_and_week_numbers():
    window = dashboard.Period(date(2024, 3, 3), date(2024, 3, 13), "custom")
    result = dashboard.workout_context(
        [dashboard.Workout.from_row(workout(3, 60, 1))], window, ""
    )
    positions = result["volume"][0]["labels"]
    assert positions == [("16.67", "KW 09"), ("50.00", "KW 10"), ("83.33", "KW 11")]


@pytest.mark.django_db
def test_shorter_range_clears_unavailable_sport_consistently(signed_in, site):
    key = dashboard.sport_key("Cycling")
    run = dict(workout(28, 3600, 12), _time=datetime.now(data.BERLIN).isoformat())
    site.side_effect = [
        workout_csv([run, workout(8, 3600, 30, name="Cycling")]),
        workout_csv([run] * 31),
    ]
    first = signed_in.get("/training/", {"range": "all", "sport": key})
    assert first.context["training"]["name"] == "Radfahren"
    assert f"range=30&amp;sport={key}".encode() in first.content
    second = signed_in.get("/training/", {"range": "30", "sport": key})
    assert second.context["training"]["sport"] == ""
    assert second.context["training"]["count"] == 31
    assert b"jetzt alle Sportarten" in second.content
    assert key.encode() not in second.content


@pytest.mark.django_db
def test_body_cards_trends_and_links_use_only_visible_metrics(signed_in, site):
    csv = """_time,metric,_value
2024-01-01T07:00:00Z,height,170
2024-01-01T07:00:00Z,body_fat_percentage,16
2024-01-02T07:00:00Z,weight_body_mass,80
2024-01-02T07:00:00Z,body_fat_percentage,20
2024-01-02T07:00:00Z,lean_body_mass,64
2024-01-02T07:00:00Z,body_mass_index,27.7
2024-01-03T07:00:00Z,body_fat_percentage,21
2024-01-03T07:00:00Z,lean_body_mass,63
2024-01-13T07:00:00Z,body_fat_percentage,22
2024-01-14T07:00:00Z,body_fat_percentage,24
"""
    site.side_effect = [response(csv), response(""), response(csv)]
    params = {"from": "2024-01-02", "to": "2024-01-14"}
    overview = signed_in.get("/", params)
    details = signed_in.get("/gewicht/", params)
    for result in [overview, details]:
        assert result.status_code == 200
        html = result.content.decode()
        assert html.count('class="plot"') == 5
        assert "Körpergröße" not in html and "Taillenumfang" not in html
        assert "Fettfreie Masse" in html and "63,5 kg" in html
        assert "Fettmasse" in html and "16,0 kg" in html and "27,7 kg/m²" in html
        assert (
            "20,0 % · Trend 18,0 %" in html
            and "+5,0" in html
            and "Prozentpunkte" in html
        )
        by_key = {metric["key"]: metric for metric in result.context["body"]}
        assert len(by_key["body_fat_percentage"]["plot"]["paths"]) == 2
        assert len(by_key["body_fat_percentage"]["plot"]["dots"]) == 4
        assert by_key["fat_mass"]["latest"] == "16,0"
    assert (
        b"/gewicht/?from=2024-01-02&amp;to=2024-01-14#lean_body_mass"
        in overview.content
    )
    assert (
        b'id="lean_body_mass"' in details.content
        and b"exakt gleichen Zeitpunkt" in details.content
    )
    assert len(details.context["details"]) == 9
    flux = site.call_args.kwargs["json"]["query"]
    for key, unit in data.BODY_UNITS.items():
        assert f'r.metric == "{key}" and r.units == "{unit}"' in flux
    assert "record_" not in flux


@pytest.mark.django_db
def test_body_without_weight_and_all_range(signed_in, site):
    site.side_effect = [
        response(
            "_time,metric,_value\n2024-01-01T10:00:00Z,waist_circumference,75\n2024-01-02T10:00:00Z,height,175\n"
        )
    ]
    result = signed_in.get("/gewicht/?range=all")
    assert result.status_code == 200 and result.context["window"].start == date(
        2024, 1, 1
    )
    assert b"75,0 cm" in result.content and b"175,0 cm" in result.content
    assert b"Gewicht" not in result.content and b"Fettmasse" not in result.content


def test_fat_mass_requires_unambiguous_pairs_at_exact_instant():
    window = dashboard.Period(date(2024, 10, 27), date(2024, 10, 27), "custom")

    def sample(time, value, metric="weight_body_mass"):
        return {"_time": f"2024-10-27T{time}Z", "metric": metric, "_value": str(value)}

    fat = "body_fat_percentage"
    rows = [
        sample("00:30:00", 80),
        sample("01:30:00", 20, fat),  # same local clock across DST
        sample("02:00:00", 80),
        sample("02:00:01", 20, fat),
        sample("03:00:00", 80),
        sample("03:00:00", 81),
        sample("03:00:00", 20, fat),
        sample("04:00:00", 80),
        sample("04:00:00", 20, fat),
        sample("04:00:00", 21, fat),
        sample("05:00:00", 80),
        sample("05:00:00", 110, fat),
    ]
    assert "fat_mass" not in {m["key"] for m in dashboard.body_context(rows, window)}
    rows += [
        sample("06:00:00", 70),
        sample("06:00:00", 70),
        sample("06:00:00", 20, fat),
        sample("07:00:00", 80),
        sample("07:00:00", 25, fat),
    ]
    derived = next(
        m for m in dashboard.body_context(rows, window) if m["key"] == "fat_mass"
    )
    assert [v for _, v in derived["samples"]] == ["20,0", "14,0"]
    assert derived["trend"] == "17,0"
