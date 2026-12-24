"""Steps and sleep on the health site with invented values only."""

from datetime import date, datetime, timedelta

import pytest

from graphyard.health_auto_export import _decode_points
from graphyard.health_site import charts, daily, data
from graphyard.health_site.dashboard import Period
from test_health_site import browser, goal_table, response, signed_in, site

__all__ = ["browser", "goal_table", "signed_in", "site"]

DAY = timedelta(days=1)


def rows(key, values):
    return [
        {"_time": f"{day}T12:00:00Z", "metric": key, "_value": str(value)}
        for day, value in values.items()
    ]


def test_numbers_read_like_the_health_app():
    assert charts.whole(8123.4) == "8.123" and charts.whole(0) == "0"
    assert charts.whole(-1234, signed=True) == "−1.234"
    assert charts.whole(0.2, signed=True) == "0"
    assert charts.hours(7.2) == "7:12" and charts.hours(6.9999) == "7:00"
    assert charts.hours(-0.25, signed=True) == "−0:15"
    assert charts.hours(0.5, signed=True) == "+0:30"
    assert charts.hours(0.001, signed=True) == "0:00"


def test_stored_day_is_the_berlin_day_all_year():
    for day in ("2026-03-29", "2026-07-01", "2026-10-25", "2026-12-31"):
        body = (
            '{"data":{"daily":[{"name":"step_count","units":"count",'
            f'"data":[{{"date":"{day}","qty":1}}]}}]}}}}'
        )
        (point,) = _decode_points(body.encode())
        nanos = int(point.to_line_protocol().rsplit(" ", 1)[1])
        stored = datetime.fromtimestamp(nanos / 1e9, data.BERLIN)
        assert stored.date().isoformat() == day


def test_today_and_missing_days_do_not_pull_down_the_average():
    today = date(2026, 12, 24)  # Thursday
    steps = {today - i * DAY: 6000 + 1000 * (i % 2) for i in range(1, 7)}
    del steps[today - 3 * DAY]
    steps[today] = 12
    window = Period(date(2026, 12, 7), today, "custom")
    walked, slept = daily.context(rows("step_count", steps), window, today)
    assert walked["today"] == "12" and walked["latest"] == "7.000"
    assert walked["last"] == today - DAY and walked["count"] == "5"
    assert walked["trend"] == "6.400"  # 7000, 6000, 6000, 7000, 6000
    labels = [dot["label"] for dot in walked["averages"]["dots"]]
    assert labels == [
        "KW 50/2026 · keine Daten",
        "KW 51/2026 · Ø 6.333 Schritte · 3 Tage",
        "KW 52/2026 · Ø 6.500 Schritte · 2 Tage",
    ]
    assert "plot" not in slept and slept["today"] is None


def test_table_names_missing_days():
    today = date(2026, 12, 24)
    values = rows("step_count", {today: 1500, today - 3 * DAY: 0}) + rows(
        "sleep_duration", {today: 432, today - 2 * DAY: 60}
    )
    window = Period(today - 30 * DAY, today, "custom")
    assert daily.table(values, window, today) == [
        (today, ["bisher 1.500", "7:12"]),
        (today - DAY, ["keine Daten", "keine Daten"]),
        (today - 2 * DAY, ["keine Daten", "1:00"]),
        (today - 3 * DAY, ["0", "keine Daten"]),
    ]
    assert daily.table([], window, today) == []
    # Values before the window only serve its averages.
    later = Period(today - DAY, today, "custom")
    lead = rows("step_count", {today - 3 * DAY: 9000})
    assert daily.table(lead, later, today) == []
    assert len(daily.table(lead + rows("step_count", {today: 1}), later, today)) == 1


@pytest.mark.parametrize(
    "days,period,count", [(90, "Woche", 14), (400, "Monat", 14), (2500, "Jahr", 7)]
)
def test_averages_per_period(days, period, count):
    today = date(2026, 12, 24)
    window = Period(today - days * DAY, today, "custom")
    values = rows("sleep_duration", {today - i * DAY: 450 for i in range(days)})
    slept = daily.context(values, window, today)[1]
    assert slept["period"] == period and slept["trend"] == "7:30"
    assert len(slept["averages"]["dots"]) == count
    assert all("Ø 7:30 h" in d["label"] for d in slept["averages"]["dots"])


@pytest.mark.django_db
def test_page_and_overview_read_only_daily_values(signed_in, site):
    csv = "_time,metric,_value\n" + "".join(
        f"2024-01-{day:02}T12:00:00Z,sleep_duration,{400 + day}\n"
        f"2024-01-{day:02}T12:00:00Z,step_count,{7000 + day}\n"
        for day in range(1, 11)
    )
    params = {"from": "2024-01-02", "to": "2024-01-12"}
    site.side_effect = [response(csv)]
    page = signed_in.get("/alltag/", params)
    html = page.content.decode()
    assert page.status_code == 200 and html.count('class="plot"') == 4
    assert "Nacht auf 10.01.2024" in html and "7.010" in html
    assert html.count("<td>keine Daten</td>") == 4  # The last two days
    flux = site.call_args.kwargs["json"]["query"]
    assert 'r._measurement == "health_daily"' in flux and "_value >= 0" in flux
    assert "record_" not in flux and "health_metric" not in flux

    site.side_effect = [response(""), response(csv), response("")]
    overview = signed_in.get("/", params).content.decode()
    assert "/alltag/?from=2024-01-02&amp;to=2024-01-12#step_count" in overview
    assert "7-Tage-Mittel 7.007" in overview and "6:50" in overview

    site.side_effect = [response("")]
    empty = signed_in.get("/alltag/", params).content.decode()
    assert empty.count("Keine Daten im Zeitraum") == 2 and "<table" not in empty
