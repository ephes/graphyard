"""Only synthetic exports and CSV responses, even with live credentials in the environment."""

import csv
import io
import json
import re
from contextlib import nullcontext
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock

import httpx
import pytest
from django.core.cache import cache
from django.test import Client, override_settings

from graphyard.health_auto_export import _decode_points
from graphyard.health_site import charts, dashboard, data, goals, training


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
    cache.clear()
    monkeypatch.setattr(data.httpx.Client, "stream", transport)
    return transport


@pytest.fixture
def signed_in(client, django_user_model, goal_table):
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
@pytest.mark.parametrize("path", ["/", "/gewicht/", "/training/", "/ziele/"])
def test_access_closed(client, django_user_model, site, path):
    assert client.get(path).url == "/login/?next=" + path
    client.force_login(django_user_model.objects.create_user(username="unknown"))
    assert client.get(path, {"user": "alice"}).status_code == 403
    site.assert_not_called()


def in_range(kwargs, timestamp):
    flux = kwargs["json"]["query"]
    left, right = map(int, re.findall(r"range\(start: (\d+), stop: (\d+)", flux)[0])
    return left <= data.local(timestamp).timestamp() < right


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
    assert client.post("/ziele/", {"delete": 1}).status_code == 403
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
    assert result["change"] == "+6,0" and result["rate"] == "+4,2"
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
        assert len(result["plot"]["paths"]) == 1
        assert result["rate_label"] == ("Pro Monat" if days == 401 else "Pro Jahr")
        assert all(dot["quiet"] for dot in result["plot"]["dots"])
        assert result["low"] == result["high"] == "68,1"
    one = dashboard.measurement_context(
        rows, dashboard.Period(start, start, "custom"), "kg"
    )
    assert one["change"] is None and one["rate"] is None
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
        workout(11, 360, 1),
        workout(10, 3240, 9),
        workout(9, 1800, None),
        workout(8, 3600, 30, name="Cycling"),
    ]
    window = dashboard.Period(date(2024, 3, 1), date(2024, 3, 31), "custom")
    rows = [dashboard.Workout.from_row(row) for row in rows]
    assert "speed_plot" not in dashboard.workout_context(rows, window, "")
    result = dashboard.workout_context(rows, window, dashboard.sport_key("Running"))
    assert result["count"] == 5 and result["covered"] == 3
    assert result["before"] == "6:00" and result["after"] == "5:00"
    assert result["delta"] == "−1:00" and result["speed"] == "5:27"
    assert result["kmh"] == "11,0"
    assert result["km"] == "22,0" and result["duration"] == "3 h 30 min"
    assert result["best"][0] == "5:00 min/km"
    assert len(result["speed_plot"]["paths"]) == 1
    assert any(
        "Trend 5:27 min/km" in dot["label"] for dot in result["speed_plot"]["dots"]
    )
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
    if not rows:
        return response("")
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
        response(""),
        workout_csv(rows),
        workout_csv(rows),
        response(""),
    ]
    params = {"from": "2024-03-01", "to": "2024-03-31", "bucket": "foreign"}
    overview = signed_in.get("/", params)
    assert overview.status_code == 200 and overview.content.count(b'class="plot"') == 3
    assert b"/gewicht/?" in overview.content and b"77,1 kg" in overview.content
    assert b"Laufen" in overview.content and b"Radfahren" in overview.content
    assert b"3 h 0 min " in overview.content and b"3 h 0 min h" not in overview.content
    training = signed_in.get(
        "/training/", dict(params, sport=dashboard.sport_key("Running"))
    )
    assert training.status_code == 200 and "−1:40" in training.content.decode()
    assert (
        b"private-route" not in training.content
        and b"private-route" not in overview.content
    )
    assert "Laufen · Pace" in training.content.decode()
    assert b">Laufen</td>" in training.content and b"Running" not in training.content
    assert b"2 h 0 min</div>" in training.content
    assert training.content.count(b'class="plot"') == 8
    assert signed_in.get("/gewicht/", {"from": "?"}).status_code == 400
    for call in site.call_args_list:
        assert 'from(bucket: "private")' in call.kwargs["json"]["query"]
        assert "foreign" not in call.kwargs["json"]["query"]


def test_axis_labels_use_calendar_boundaries_and_german_numbers():
    def labels(start, end):
        return [text for _, text in charts.calendar_labels(start, end)]

    end = date(2024, 12, 22)
    assert labels(date(2024, 12, 20), end) == ["20.12.", "21.12.", "22.12."]
    assert labels(date(2024, 11, 23), end)[0] == "25.11."
    assert labels(date(2024, 9, 24), end) == ["Okt", "Nov", "Dez"]
    assert labels(date(2022, 12, 22), end) == ["Jan 23", "Jul 23", "Jan 24", "Jul 24"]
    assert labels(date(2019, 12, 23), end) == [str(y) for y in range(2020, 2025)]
    assert labels(end, end) == ["22.12.24"]
    weeks = [date(2024, 1, 1) + timedelta(weeks=i) for i in range(20)]
    assert [x for _, x in charts.bar_labels(weeks, "week")] == [
        "Jan",
        "Feb",
        "Mär",
        "Apr",
        "Mai",
    ]
    assert charts.decimal(-0.5, signed=True) == "−0,5"
    assert charts.decimal(12345.6) == "12.345,6" and charts.total(3427.2) == "3.427"
    assert charts.big_duration(360000) == "100 h"


def test_long_ranges_show_yearly_volume_without_weekly_hairlines():
    rows = [session("2024-03-01T10:00Z", 5), session("2017-03-01T10:00Z", 7)]
    window = dashboard.Period(date(2016, 6, 1), date(2024, 6, 1), "custom")
    result = dashboard.workout_context(rows, window, "")
    assert result["volume_period"] == "Jahr" and "weekly" not in result
    for end, period in [(date(2023, 12, 31), "Monat"), (date(2024, 1, 2), "Jahr")]:
        window = dashboard.Period(date(2018, 1, 1), end, "custom")
        inside = [session("2020-03-01T10:00Z", 5)]
        context = dashboard.workout_context(inside, window, "")
        assert context["volume_period"] == period
    dots = result["volume"][0]["dots"]
    assert len(dots) == 9 and dots[1]["label"] == "2017 · Anzahl 1"


def test_table_tempo_uses_the_unit_of_each_sport():
    ride = session("2024-03-01T10:00Z", 10, 1800, "Cycling")
    assert training.tempo(ride) == "20,0 km/h"
    assert training.tempo(session("2024-03-01T10:00Z", 5)) == "6:00 min/km"
    assert training.tempo(session("2024-03-01T10:00Z", None)) == "–"


def test_conflicting_measurements_keep_every_value():
    when = data.local("2024-03-01T10:00Z")
    body = [
        {"samples": [(when, "70,0"), (when, "71,0"), (when, "70,0")]},
        {"samples": [(when, "20")]},
    ]
    assert dashboard.measurement_rows(body) == [
        ("01.03.2024 · 11:00", ["70,0 / 71,0", "20"])
    ]
    body[1]["samples"] = [(when + timedelta(seconds=5), "20")]
    assert dashboard.measurement_rows(body) == [
        ("01.03.2024 · 11:00:05", ["–", "20"]),
        ("01.03.2024 · 11:00:00", ["70,0 / 71,0", "–"]),
    ]


def test_line_only_points_sit_on_the_line():
    start, end = date(2024, 1, 1), date(2024, 3, 1)
    marks = [charts.Mark(start, 10, "", 12), charts.Mark(end, 20, "", 14)]
    plot = charts.chart(marks, start, end, "kg", line_only=True)
    points = [point.split(",")[1] for point in plot["paths"][0].split()]
    assert [dot["y"] for dot in plot["dots"]] == points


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
            + "".join(
                f"2024-01-02T10:{minute:02}:00Z,64.748232,weight_body_mass\n"
                for minute in range(32)
            )
        )
    ]
    result = signed_in.get("/gewicht/?from=2024-01-01&to=2024-01-02&page=2")
    assert result.status_code == 200 and len(result.context["details"]) == 2
    assert b"from=2024-01-01&amp;to=2024-01-02&amp;page=1" in result.content
    assert b"64.748232" not in result.content


@pytest.mark.django_db
def test_flux_window_is_local_and_bounded_before_download(signed_in, site):
    site.side_effect = [response(""), response(""), response("")]
    params = {"from": "2024-03-31", "to": "2024-03-31"}
    assert signed_in.get("/", params).status_code == 200
    weight, everyday, training = [
        c.kwargs["json"]["query"] for c in site.call_args_list
    ]
    # 23-hour Berlin day, plus six calendar days of weight history only.
    assert "range(start: 1711321200, stop: 1711922400)" in weight
    assert "range(start: 1711321200, stop: 1711922400)" in everyday
    assert "range(start: 1711839600, stop: 1711922400)" in training
    assert (
        signed_in.get("/training/", {"from": "invalid", "to": "2024-03-31"}).status_code
        == 400
    )
    assert site.call_count == 3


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
    with httpx.Client(trust_env=False) as client:
        rows = data.query(
            client,
            {"bucket": "synthetic", "token": "fake"},
            data.WORKOUTS,
            date(2024, 1, 1),
            date(2024, 1, 1),
        )
        assert next(rows)["name"] == "Run"
        rows.close()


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

    def exports(*args, **kwargs):
        return workout_csv(
            [
                row
                for row in [run, workout(8, 3600, 30, name="Cycling")]
                if in_range(kwargs, row["_time"])
            ]
        )

    site.side_effect = exports
    first = signed_in.get("/training/", {"range": "all", "sport": key})
    assert first.context["training"]["name"] == "Radfahren"
    assert f"range=30&amp;sport={key}".encode() in first.content
    site.side_effect = [workout_csv([run] * 31)]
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
    site.side_effect = [response(csv), response(""), response(""), response(csv)]
    params = {"from": "2024-01-02", "to": "2024-01-14"}
    overview = signed_in.get("/", params)
    details = signed_in.get("/gewicht/", params)
    for result in [overview, details]:
        assert result.status_code == 200
        html = result.content.decode()
        assert html.count('class="plot"') == (1 if result is overview else 5)
        assert "Körpergröße" not in html and "Taillenumfang" not in html
        assert "Fettfreie Masse" in html and "63,0" in html
        assert "Fettmasse" in html and "16,0" in html and "27,7" in html
        assert "+5,0" in html and "Prozentpunkte" in html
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
    assert "63,5 <small>kg" in details.content.decode()
    assert "20,0 % · Trend 18,0 %" in details.content.decode()
    assert [values for _, values in details.context["details"]] == [
        ["–", "24,0", "–", "–", "–"],
        ["–", "22,0", "–", "–", "–"],
        ["–", "21,0", "–", "63,0", "–"],
        ["80,0", "20,0", "16,0", "64,0", "27,7"],
    ]
    flux = site.call_args.kwargs["json"]["query"]
    for key, unit in data.BODY_UNITS.items():
        assert f'r.metric == "{key}" and r.units == "{unit}"' in flux
    assert "record_" not in flux


@pytest.mark.django_db
def test_body_without_weight_and_all_range(signed_in, site):
    def exports(*args, **kwargs):
        return response(
            "_time,metric,_value\n"
            + "".join(
                row + "\n"
                for row in (
                    "2024-01-01T10:00:00Z,waist_circumference,75",
                    "2024-01-02T10:00:00Z,height,175",
                )
                if in_range(kwargs, row.split(",")[0])
            )
        )

    site.side_effect = exports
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


def session(stamp, distance, seconds=1800, sport="Running"):
    return dashboard.Workout(data.local(stamp), sport, seconds, distance)


@pytest.mark.parametrize("name", ["Running", "Walking", "Hiking", "Cycling"])
def test_quarters_and_minimum_distances(name):
    bike = name == "Cycling"
    a, b, c = (10, 25, 50) if bike else (5, 10, 15)
    assert [training.band(name, k) for k in (a - 0.01, a, b, c)] == [0, 1, 2, 3]
    rows = [
        session(stamp, km, seconds, name)
        for stamp, km, seconds in [
            ("2024-03-31T21:59:59Z", a, 1800),
            ("2024-03-31T22:00:00Z", a, 1500),
            ("2024-05-01T22:00:00Z", a + 1, 1800),
            ("2024-05-02T22:00:00Z", a, 0),
            ("2024-05-03T22:00:00Z", None, 70),
            ("2024-10-01T22:00:00Z", b, 7200),
        ]
    ]
    result = dashboard.workout_context(
        rows, dashboard.Period(date(2024, 1, 1), date(2024, 12, 31), "custom"), ""
    )
    assert result["unit"] == ("km/h" if bike else "min/km")
    assert [k for k, _ in result["efforts"]] == [a, b]
    assert result["efforts"][0][1][3] == "01.04.2024"
    _, duration, tempo = result["bands"][0]
    assert len(duration["dots"]) == 4
    assert "Q1 2024" in duration["dots"][0]["label"]
    assert "Ø 0:27:30" in duration["dots"][1]["label"]
    assert ("22,9 km/h" if bike else "5:00 min/km") in tempo["dots"][1]["label"]
    assert len(tempo["dots"]) == 2 and len(tempo["paths"]) == 1
    # Faster is up, for pace and for speed.
    assert float(tempo["dots"][1]["y"]) < float(tempo["dots"][0]["y"])
    assert result["longest"][0][0] == date(2024, 10, 1)


def test_partial_week_prior_history_and_missing_distance():
    rows = [
        session("2024-04-04T12:00Z", None, 7200),
        session("2024-04-03T12:00Z", 5),
        session("2024-04-01T12:00Z", 99),
        session("2024-03-31T12:00Z", 12, 3600),
        session("2024-03-31T12:00Z", 500, 3600, "Cycling"),
    ]
    window = dashboard.Period(date(2024, 4, 3), date(2024, 4, 4), "custom")
    result = dashboard.workout_context(rows, window, dashboard.sport_key("Cycling"))
    assert result["cleared"] and result["count"] == 2
    assert result["longest"] == [
        (date(2024, 4, 1), "5,0 km · 03.04.", "2:00:00 · 04.04.")
    ]
    hours, km = result["weekly"]
    assert "2 h 30 min · Ø davor 0 h 15 min" in hours["dots"][0]["label"]
    assert "5,0 km · Ø davor 3,0 km" in km["dots"][0]["label"]
    assert km["paths"]
    assert "weekly" not in dashboard.workout_context([], window, "")


def test_elapsed_progress_and_active_calendar():
    now = data.local("2024-02-15T11:00Z")
    rows = [
        session("2024-02-11T23:00Z", 5),
        session("2024-02-11T22:59Z", 10),
        session("2024-02-12T10:00Z", None),
        session("2024-02-15T12:00Z", 100),
    ]
    assert goals.bounds("month", now.date()) == (date(2024, 2, 1), date(2024, 3, 1))
    assert goals.bounds("week", date(2025, 1, 1)) == (
        date(2024, 12, 30),
        date(2025, 1, 6),
    )
    assert goals.bounds("year", now.date()) == (date(2024, 1, 1), date(2025, 1, 1))
    result = goals.progress("week", 10, rows, now)
    assert (
        result["percent"] == result["elapsed"] == 50 and result["status"] == "Im Plan"
    )
    assert goals.progress("sessions", 5, rows, now)["status"] == "Im Rückstand"
    assert goals.progress("month", 30, rows, now)["percent"] == 50
    assert goals.progress("year", 12, rows, now)["status"] == "Erreicht"
    assert goals.progress("pace1", 360, rows, now)["status"] == "Erreicht"
    assert goals.progress("pace1", 300, rows, now)["status"] == "Offen"
    assert goals.progress("pace0", 300, rows, now)["actual"] == "–"
    bike = session("2024-02-14T11:00Z", 12, 1800, "Cycling")
    assert goals.progress("speed1", 30, [bike], now)["percent"] == 80
    assert goals.progress("sessions", 1, [], now)["percent"] == 0


def test_suggestions_use_eight_completed_weeks():
    monday = data.local("2024-05-06T08:00Z")
    rows = [
        dashboard.Workout(monday - timedelta(weeks=i), "Running", 1800, 5)
        for i in range(10)
    ]
    assert goals.suggestions(rows, monday.date()) == {
        "sessions": 1,
        "week": Decimal("5.2"),
    }
    assert not goals.suggestions(rows[:4], monday.date())
    assert not goals.suggestions(rows[3:], monday.date())
    assert goals.suggestions(
        rows + [session("2024-05-03T08:00Z", None)], monday.date()
    ) == {"sessions": 1}


@pytest.mark.parametrize(
    "name,kind,value",
    [
        ("Running", "week", "0"),
        ("Running", "week", "-1"),
        ("Running", "week", "NaN"),
        ("Running", "sessions", "1.5"),
        ("Running", "sessions", "101"),
        ("Cycling", "pace1", "5:00"),
        ("Running", "speed0", "20"),
        ("Running", "pace0", "5:60"),
        ("Running", "pace1", "0:00"),
        ("Running", "pace4", "5:20"),
        ("Other", "week", "50"),
    ],
)
def test_invalid_goal(name, kind, value):
    form = goals.GoalForm(
        ["Running", "Cycling"],
        {"sport": dashboard.sport_key(name), "kind": kind, "target": value},
    )
    assert not form.is_valid()


@pytest.fixture
def goal_table(settings, transactional_db):
    from django.db import connection

    settings.INSTALLED_APPS = [*settings.INSTALLED_APPS, "graphyard.health_site"]
    from graphyard.health_site.models import TrainingGoal

    with connection.schema_editor() as editor:
        editor.create_model(TrainingGoal)
    yield TrainingGoal
    with connection.schema_editor() as editor:
        editor.delete_model(TrainingGoal)


def test_goal_isolation_csrf_and_validation(
    goal_table, browser, site, settings, django_user_model
):
    settings.HEALTH_ACCOUNTS = {
        **settings.HEALTH_ACCOUNTS,
        "bob": {"bucket": "other", "token": "fake"},
    }
    site.side_effect = lambda *args, **kwargs: response("")
    path = "/ziele/"
    alice, bob = [
        django_user_model.objects.create_user(username=name)
        for name in ("alice", "bob")
    ]
    browser.force_login(alice)

    def csrf():
        page = browser.get(path, {"user": "alice"})
        assert page.status_code == 200 and "no-store" in page["Cache-Control"]
        return login_fields(page)["csrfmiddlewaretoken"]

    fields = {
        "sport": dashboard.sport_key("Running"),
        "kind": "month",
        "target": "17,5",
    }
    assert browser.post(path, fields).status_code == 403
    fields["csrfmiddlewaretoken"] = csrf()
    assert browser.post(path, dict(fields, target="0")).status_code == 400
    assert not goal_table.objects.exists()
    assert browser.post(path, fields).url == path
    first = goal_table.objects.get()
    assert first.owner == alice and first.target == 17.5
    assert b"17,5" in browser.get(path).content
    browser.force_login(bob)
    assert not browser.get(path, {"owner": alice.pk}).context["cards"]
    assert 'from(bucket: "other")' in site.call_args.kwargs["json"]["query"]
    fields.update(csrfmiddlewaretoken=csrf(), owner=alice.pk, pk=first.pk, target="42")
    assert browser.post(path, fields).url == path
    assert browser.post(path, dict(fields, target="43")).url == path
    assert goal_table.objects.get(owner=bob).target == 43
    assert (
        browser.post(path, {"delete": first.pk, "csrfmiddlewaretoken": csrf()}).url
        == path
    )
    assert goal_table.objects.get(owner=alice).target == 17.5
    browser.force_login(alice)
    assert browser.post(path, {"delete": first.pk}).status_code == 403
    assert (
        browser.post(path, {"delete": first.pk, "csrfmiddlewaretoken": csrf()}).url
        == path
    )
    assert not goal_table.objects.filter(owner=alice).exists()


def test_accept_suggestion_and_pace_goal(goal_table, signed_in, site):
    now = datetime.now(data.BERLIN)
    monday = dashboard.period_start(now.date(), False)
    rows = [
        dict(workout(1, 1800, 5), _time=f"{monday - timedelta(weeks=i)}T09:00Z")
        for i in range(1, 9)
    ]
    site.side_effect = lambda *args, **kwargs: workout_csv(rows)
    page = signed_in.get("/ziele/")
    assert page.status_code == 200
    assert not goal_table.objects.exists()
    key, _, kind, _, value = next(
        idea for idea in page.context["ideas"] if idea[2] == "week"
    )
    assert (
        signed_in.post("/ziele/", {"sport": key, "kind": kind, "target": value}).url
        == "/ziele/"
    )
    assert goal_table.objects.get().target == Decimal("5.20")
    assert (
        signed_in.post("/ziele/", {"sport": key, "kind": "pace1", "target": "5:30"}).url
        == "/ziele/"
    )
    assert goal_table.objects.get(kind="pace1").target == 330
    page = signed_in.get("/ziele/")
    assert b"5:30 min/km" in page.content
    assert [idea[2] for idea in page.context["ideas"]] == ["sessions"]


def test_pace_ticks_use_minutes_and_seconds():
    first = date(2024, 3, 1)
    last = date(2024, 3, 31)
    plot = dashboard.chart(
        [dashboard.Mark(first, 245, ""), dashboard.Mark(last, 410, "")],
        first,
        last,
        "min/km",
    )
    assert [label for _, label in plot["ticks"]] == ["4:00", "5:00", "6:00", "7:00"]


def test_running_pace_weights_and_previous_berlin_period(signed_in, site):
    rows = [
        session("2024-03-27T22:59:59Z", 5, 1200),  # before both three-day ranges
        session("2024-03-27T23:00:00Z", 2, 840),
        session("2024-03-30T22:59:59Z", 2, 720),
        session("2024-03-30T23:00:00Z", 1, 420),
        session("2024-03-31T22:00:00Z", 3, 900, "Laufen"),
        session("2024-04-02T21:59:59Z", 1, 360),
        session("2024-04-01T10:00:00Z", 3, 900, "Walking"),
    ]
    window = dashboard.Period(date(2024, 3, 31), date(2024, 4, 2), "custom")
    result = dashboard.workout_context(rows, window, "")
    run = result["running"]
    assert result["count"] == 4 and run["count"] == 3
    assert run["average"] == "5:36" and run["reached"]
    assert run["previous"] == "6:30" and run["change"] == "−0:54"
    assert run["month"] == date(2024, 4, 1) and run["best"] == "5:15"
    assert run["share"] == "33,3" and run["faster"] == 1
    assert run["suggested"] and run["target"] == "6:00"
    plot = run["plot"]
    assert len(plot["averages"]) == len(plot["paths"]) == 1
    assert len(plot["dots"]) == 5
    assert float(plot["ticks"][0][0]) < float(plot["ticks"][-1][0])
    assert "KW 14/2024 · Ø 5:15 min/km · Trend 5:36" in next(
        dot["label"] for dot in plot["dots"] if "KW 14" in dot["label"]
    )
    site.side_effect = [response("")]
    # 35 days reach further back than the four full weeks for the volume bars.
    result = signed_in.get("/training/?from=2024-03-31&to=2024-05-04")
    start = int(datetime(2024, 2, 25, tzinfo=data.BERLIN).timestamp())
    assert f"range(start: {start}," in site.call_args.kwargs["json"]["query"]
    assert b"Keine auswertbaren" in result.content


def test_running_limits_and_empty_periods():
    window = dashboard.Period(date(2024, 3, 1), date(2025, 4, 30), "custom")
    invalid = [
        session("2024-03-01T10:00Z", km, seconds)
        for km, seconds in [(None, 300), (0.99, 300), (1, 149), (1, 901), (1, 0)]
    ]
    for rows in [[], invalid]:
        result = dashboard.workout_context(rows, window, "")
        assert result["running"] == {"target": "6:00", "suggested": True}
        assert "speed_plot" not in result
    rows = invalid + [
        session("2024-03-31T21:59:59Z", 1, 150),
        session("2024-03-31T22:00:00Z", 1, 900),
        session("2024-10-01T10:00:00Z", 4, 1200),
    ]
    result = dashboard.workout_context(rows, window, "")
    run = result["running"]
    assert result["count"] == len(rows) and run["count"] == 3
    assert run["average"] == "6:15" and not run["reached"]
    assert run["change"] is None
    plot = run["plot"]
    assert len(plot["averages"]) == len(plot["paths"]) == 1
    labels = [d["label"] for d in plot["dots"] if d["average"]]
    assert len(labels) == 3
    assert "03/2024 · Ø 2:30" in labels[0]
    assert "04/2024 · Ø 15:00" in labels[1]
    assert "Trend 5:00" in labels[2]
    cycling = [session("2024-04-01T10:00:00Z", 1, 90, "Cycling")]
    bike = dashboard.workout_context(
        rows + cycling, window, dashboard.sport_key("Cycling")
    )
    assert "running" not in bike and bike["speed"] == "40,0"


def test_running_axis_and_target_outside_observed_range():
    start = date(2024, 3, 1)
    plot = dashboard.chart(
        [
            dashboard.Mark(start, 345, "fast", 345),
            dashboard.Mark(start, 360, "slow", 355),
        ],
        start,
        start,
        "min/km",
        target=405,
        invert=True,
    )
    ticks = {label: float(y) for y, label in plot["ticks"]}
    speed = dashboard.chart(
        [dashboard.Mark(start, 10, "")], start, start, "km/h", target=12
    )
    assert float(speed["target_y"]) < float(speed["dots"][0]["y"])
    assert ticks["5:45"] < ticks["6:00"] < ticks["6:45"]
    assert float(plot["target_y"]) == ticks["6:45"] <= 100
    assert [float(d["y"]) for d in plot["dots"]] == [ticks["5:45"], ticks["6:00"]]


def test_running_goal_and_overview_are_private(
    goal_table, signed_in, site, settings, django_user_model
):
    bob = django_user_model.objects.create_user(username="bob")
    settings.HEALTH_ACCOUNTS = {
        **settings.HEALTH_ACCOUNTS,
        "bob": {"bucket": "other", "token": "fake"},
    }
    row = dict(workout(1, 1800, 5), _time=datetime.now(data.BERLIN).isoformat())
    site.side_effect = lambda *a, **kw: (
        workout_csv([row] if in_range(kw, row["_time"]) else [])
        if "health_workout" in kw["json"]["query"]
        else response("")
    )
    page = signed_in.get("/training/")
    assert page.context["window"].key == "5y"
    assert page.content.count(b'<line class="target"') == 1
    assert b"6:00 min/km (Vorschlag)" in page.content
    assert b"Ziel offen" in page.content and b"0,0 %" in page.content
    assert not goal_table.objects.exists()
    for value in ("2:30", "5:60", "15:01"):
        assert signed_in.post("/ziele/", {"running_pace": value}).status_code == 400
    for value in ("5:45", "6:10"):
        assert (
            signed_in.post("/ziele/", {"running_pace": value, "owner": bob.pk}).url
            == "/ziele/"
        )
    goal = goal_table.objects.get()
    assert goal.target == 370 and goal.owner.username == "alice"
    assert b'value="6:10"' in signed_in.get("/ziele/").content
    for path in ("/", "/training/"):
        page = signed_in.get(path)
        assert b"Ziel erreicht" in page.content and b"6:10 min/km" in page.content
        assert page.context["training"]["running"]["share"] == "100,0"
    signed_in.force_login(bob)
    assert (
        b"6:00 min/km (Vorschlag)"
        in signed_in.get("/", {"owner": goal.owner.pk}).content
    )
    assert signed_in.post("/ziele/", {"delete": goal.pk}).status_code == 302
    assert goal_table.objects.exists()
    signed_in.force_login(goal.owner)
    assert signed_in.post("/ziele/", {"delete": goal.pk}).status_code == 302
    assert b"6:00 min/km (Vorschlag)" in signed_in.get("/training/").content


def test_block_history_matches_single_read_across_dst_and_boundaries(monkeypatch):
    end = date(2024, 10, 27) + timedelta(days=95)
    start = end - timedelta(days=810)
    account = {"bucket": "test", "token": "fixture"}
    dates = [start + timedelta(days=i) for i in range(811)]
    stamps = [
        datetime.combine(day, datetime.min.time(), data.BERLIN).isoformat()
        for day in dates
    ]
    rows = [
        {"_time": stamp, "metric": metric, "_value": value}
        for stamp in stamps
        for metric, value in [("weight_body_mass", "70"), ("body_fat_percentage", "20")]
    ]
    runs = [dict(workout(1, 1800, 5), _time=stamp) for stamp in reversed(stamps)]

    def query(client, config, pipeline, left, right):
        assert config == account
        for row in rows if pipeline == data.BODY else runs:
            if left <= data.local(row["_time"]).date() <= right:
                yield row

    monkeypatch.setattr(data, "query", query)
    with httpx.Client(trust_env=False) as client:
        args = client, "alice", account
        actual = data.history(*args, data.BODY, start, end, dict)
        assert actual == rows
        window = dashboard.Period(start, end, "custom")
        assert dashboard.body_context(actual, window) == dashboard.body_context(
            rows, window
        )
        assert data.history(
            *args, data.WORKOUTS, start, end, dashboard.Workout.from_row
        ) == [dashboard.Workout.from_row(row) for row in runs]
    spans = data.blocks(date(1969, 12, 26), end, data.BODY)
    assert spans[0][1] == end and spans[-1][0] == date(1970, 1, 1)
    assert all(a[0] == b[1] + timedelta(days=1) for a, b in zip(spans, spans[1:]))


def test_history_cache_scope_expiry_and_uploads(monkeypatch):
    from django.core.cache.backends import locmem

    now = 1000
    monkeypatch.setattr(locmem.time, "time", lambda: now)
    end = date(2024, 12, 31)
    start = end - timedelta(days=105)
    current, old = 1, 2
    account = {"bucket": "test", "token": "fixture"}

    def query(client, config, pipeline, left, right):
        yield workout(1, 1800, current if right == end else old)

    transport = Mock(side_effect=query)
    monkeypatch.setattr(data, "query", transport)
    with httpx.Client(trust_env=False) as client:

        def read(name="alice", config=account):
            return [
                w.km
                for w in data.history(
                    client,
                    name,
                    config,
                    data.WORKOUTS,
                    start,
                    end,
                    dashboard.Workout.from_row,
                )
            ]

        assert read() == [1, 2]
        old = 3
        assert read() == [1, 2] and transport.call_count == 3
        assert read("bob") == [1, 3]
        assert read(config=dict(account, bucket="other")) == [1, 3]
        assert read(config=dict(account, token="rotated")) == [1, 3]
        with override_settings(HEALTH_ORG="other"):
            assert read() == [1, 3]
        now += 61
        assert read() == [1, 3]
        current, old = 4, 5
        assert read() == [4, 5]
        transport.side_effect = ValueError
        with pytest.raises(ValueError):
            read()


@pytest.mark.parametrize("pipeline,days", [(data.BODY, 96), (data.WORKOUTS, 365)])
def test_96th_day_refreshes_and_97th_expires(monkeypatch, pipeline, days):
    import time

    now = 1000
    monkeypatch.setattr(time, "time", lambda: now)
    end = date(2024, 12, 31)
    day96 = end - timedelta(days=95)
    day97 = day96 - timedelta(days=1)
    start = day96 - timedelta(days=days + 1)
    assert data.blocks(start, end, pipeline) == [
        (day96, end),
        (start + timedelta(days=1), day97),
        (start, start),
    ]
    samples = {day96: "recent", day97: "old"}

    def query(client, config, flux, left, right):
        for day, value in samples.items():
            if left <= day <= right:
                yield {"_value": value}

    monkeypatch.setattr(data, "query", query)
    with httpx.Client(trust_env=False) as client:

        def read():
            return set(
                data.history(
                    client,
                    "alice",
                    {"bucket": "test", "token": "fixture"},
                    pipeline,
                    start,
                    end,
                    lambda row: row["_value"],
                )
            )

        assert read() == {"recent", "old"}
        samples[day96] = "changed"
        assert read() == {"changed", "old"}
        samples[day97] = "backfill"
        assert read() == {"changed", "old"}
        now += 61
        assert read() == {"changed", "backfill"}


def test_one_reading_exported_exactly_and_rounded_counts_once():
    window = dashboard.Period(date(2024, 3, 1), date(2024, 3, 2), "custom")
    rows = [
        {"_time": f"2024-03-{stamp}:00Z", "metric": metric, "_value": str(value)}
        for stamp, metric, value in (
            ("01T06:00", "weight_body_mass", 80.04),
            ("01T06:00", "weight_body_mass", 80),
            ("01T06:00", "body_fat_percentage", 20.049),
            ("01T06:00", "body_fat_percentage", 20.04900000000001),
            ("01T06:00", "body_fat_percentage", 20),
            ("01T20:00", "weight_body_mass", 83),
            ("02T06:00", "weight_body_mass", 80),
            ("02T06:00", "weight_body_mass", 80.1),
            ("02T06:00", "body_fat_percentage", 20),
        )
    ]
    metrics = {m["key"]: m for m in dashboard.body_context(rows, window)}
    # The second day has two different weights, so there is no pair.
    assert [value for _, value in metrics["fat_mass"]["samples"]] == ["16,0"]
    assert metrics["body_fat_percentage"]["count"] == "2"
    assert metrics["weight_body_mass"]["count"] == "4"
    first_day = metrics["weight_body_mass"]["plot"]["dots"][0]["label"]
    assert first_day.endswith("Trend 81,5 kg")


@pytest.mark.parametrize(("copy", "count"), [("20.05", 1), ("20.05005", 2)])
def test_copies_are_at_most_half_a_decimal_apart(copy, count):
    rows = [
        {"_time": "2024-03-01T06:00:00Z", "metric": "height", "_value": value}
        for value in ("20", copy)
    ]
    assert len(dashboard.readings(rows)["height"]) == count


def test_invalid_range_explains_itself_and_keeps_the_entries(signed_in, site):
    query = {"from": "2026-03-20", "to": "2026-03-10", "sport": "abc"}
    result = signed_in.get("/training/", query)
    page = result.content.decode()
    assert result.status_code == 400
    assert "„Von“ darf nicht nach „Bis“ liegen" in page
    assert 'name="from"' in page and 'value="2026-03-20"' in page
    assert 'name="to"' in page and 'value="2026-03-10"' in page
    assert '<input type="hidden" name="sport" value="abc">' in page
    site.assert_not_called()


def test_an_outage_keeps_the_navigation(signed_in, site):
    site.side_effect = httpx.ConnectError("private-marker")
    result = signed_in.get("/")
    page = result.content.decode()
    assert result.status_code == 503 and "private-marker" not in page
    assert "Daten derzeit nicht verfügbar" in page
    assert 'name="viewport"' in page
    assert 'href="/versuche/"' in page and 'action="/logout/"' in page


@pytest.mark.django_db
def test_an_account_without_data_can_still_log_out(client, django_user_model):
    client.force_login(django_user_model.objects.create_user(username="nobody"))
    result = client.get("/")
    assert result.status_code == 403
    assert b"Kein Zugriff" in result.content and b'action="/logout/"' in result.content


@pytest.mark.parametrize(("path", "link"), [("/ziele/", "/ziele/"), ("/logout/", "/")])
def test_a_form_from_an_old_tab_explains_what_to_do(
    goal_table, browser, django_user_model, path, link, site
):
    browser.force_login(django_user_model.objects.create_user(username="alice"))
    result = browser.post(path, {"csrfmiddlewaretoken": "x" * 64, "target": "secret"})
    page = result.content.decode()
    assert result.status_code == 403 and "no-store" in result["Cache-Control"]
    assert "nichts geändert" in page and f'<a href="{link}">Seite neu laden</a>' in page
    assert "DEBUG" not in page and "secret" not in page
    site.assert_not_called()
