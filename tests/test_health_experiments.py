"""Experiments page with invented weights, workouts and accounts only."""

import os
import subprocess
import sys
from datetime import date, timedelta
from decimal import Decimal

import httpx
import pytest
from django.db import IntegrityError, connection, transaction

from graphyard.health_site import charts, data, experiments
from test_health_site import browser, login_fields, site

__all__ = ["browser", "site"]

DAY = timedelta(days=1)
TODAY = date(2027, 3, 24)
START = date(2027, 3, 1)
PATH = "/versuche/"


@pytest.fixture
def tables(settings, transactional_db):
    settings.INSTALLED_APPS = [*settings.INSTALLED_APPS, "graphyard.health_site"]
    from graphyard.health_site import models

    created = [
        models.Experiment,
        models.CheckIn,
        models.Break,
        models.WeightLimit,
    ]
    with connection.schema_editor() as editor:
        for model in created:
            editor.create_model(model)
    yield models
    with connection.schema_editor() as editor:
        for model in reversed(created):
            editor.delete_model(model)


@pytest.fixture
def today(monkeypatch):
    def travel(day):
        monkeypatch.setattr(experiments, "current_day", lambda: day)

    travel(TODAY)
    return travel


@pytest.fixture
def alice(client, django_user_model, tables, site, today):
    user = django_user_model.objects.create_user(username="alice")
    client.force_login(user)
    return user


@pytest.fixture
def samples(monkeypatch):
    """Replace InfluxDB. The list of read spans shows how often it was asked."""
    rows = {data.BODY: [], data.WORKOUTS: [], data.DAILY: []}
    calls = []

    def query(client, account, pipeline, start, end):
        calls.append((pipeline, start, end))
        assert client.timeout.read == 5
        for row in rows[pipeline]:
            if start <= data.local(row["_time"]).date() <= end:
                yield row

    monkeypatch.setattr(data, "query", query)

    def fill(weights=None, workouts=(), steps=None):
        rows[data.BODY] = [
            {"_time": f"{day}T06:00:00Z", "metric": metric, "_value": str(value)}
            for day, kg in sorted((weights or {}).items())
            for metric, value in (("weight_body_mass", kg), ("body_mass_index", 1))
        ]
        rows[data.WORKOUTS] = [
            {"_time": f"{day}T09:00:00Z", "name": "Running", "duration": "1800"}
            for day in sorted(workouts, reverse=True)
        ]
        rows[data.DAILY] = [
            {"_time": f"{day}T12:00:00Z", "metric": metric, "_value": str(value)}
            for day, count in sorted((steps or {}).items())
            for metric, value in (("sleep_duration", 420), ("step_count", count))
        ]
        return calls

    def rename(names):
        """Workouts from the oldest on."""
        for row, name in zip(reversed(rows[data.WORKOUTS]), names, strict=True):
            row["name"] = name

    fill.rename = rename
    return fill


def line(first, days, base, per_week, wobble=0.4):
    return {
        first + i * DAY: base + per_week * i / 7 + wobble * (-1) ** i
        for i in range(days)
    }


def run(tables, owner, start=START, ticks=(), **fields):
    item = tables.Experiment.objects.create(
        owner=owner, title=fields.pop("title", "Example"), start=start, **fields
    )
    for day in ticks:
        item.checkin_set.create(day=day, done=True)
    return item


def every_day(first, count):
    return [first + i * DAY for i in range(count)]


def post(client, action, **fields):
    return client.post(PATH, {"action": action, **fields})


@pytest.mark.django_db
def test_access_closed(client, django_user_model, site):
    for path in (PATH, PATH + "1/"):
        assert client.get(path).url == "/login/?next=" + path
    client.force_login(django_user_model.objects.create_user(username="unknown"))
    assert client.get(PATH).status_code == 403
    assert client.post(PATH, {"action": "check"}).status_code == 403
    site.assert_not_called()


def test_one_tap_ticks_and_never_reads_influx(client, alice, tables, site):
    item = run(tables, alice)
    for _ in range(2):
        response = post(client, "check", id=item.pk, day=TODAY, done="1")
        assert response.url == PATH + "#heute"
        assert [(c.day, c.done) for c in item.checkin_set.all()] == [(TODAY, True)]
    assert (
        post(client, "check", id=item.pk, day=TODAY - DAY, done="0").status_code == 302
    )
    assert item.checkin_set.get(day=TODAY - DAY).done is False
    assert post(client, "check", id=item.pk, day=TODAY, done="").status_code == 302
    assert item.checkin_set.count() == 1
    site.assert_not_called()


def test_whole_life_of_an_experiment_without_influx(client, alice, tables, site):
    fields = {"title": "First", "what": "Something", "weekly": "", "days": "56"}
    assert post(client, "save", **fields).url == PATH + "#naechste"
    assert post(client, "save", **dict(fields, title="Second")).status_code == 302
    first, second = tables.Experiment.objects.order_by("position")
    assert first.title == "First" and first.start is None
    post(client, "up", id=second.pk)
    queue = tables.Experiment.objects.order_by("position", "pk")
    assert [e.title for e in queue] == ["Second", "First"]
    post(client, "up", id=second.pk)
    assert [e.title for e in queue.all()] == ["Second", "First"]
    assert post(client, "start", id=first.pk).url == PATH + "#heute"
    assert post(client, "pause", start=TODAY).status_code == 302
    assert post(client, "pause", start=TODAY).status_code == 302
    assert tables.Break.objects.get().end is None
    assert post(client, "resume").status_code == 302
    assert not tables.Break.objects.exists()
    edited = dict(fields, title="Changed", days="84", start=TODAY - 3 * DAY)
    assert post(client, "save", id=first.pk, **edited).url == PATH + "#heute"
    first.refresh_from_db()
    assert (first.title, first.days, first.start) == ("Changed", 84, TODAY - 3 * DAY)
    assert post(client, "finish", id=first.pk, kept="1").status_code == 302
    first.refresh_from_db()
    assert first.end == TODAY and first.kept is True
    post(client, "finish", id=first.pk, kept="0")
    first.refresh_from_db()
    assert first.end == TODAY and first.kept is False
    assert post(client, "delete", id=first.pk).status_code == 302
    assert tables.Experiment.objects.get() == second
    site.assert_not_called()


@pytest.mark.parametrize(
    "day,done",
    [
        (TODAY + DAY, "1"),
        (TODAY - 7 * DAY, "1"),
        (TODAY - 3 * DAY, "1"),  # break
        (TODAY - 5 * DAY, "1"),  # before the start
        (TODAY, "2"),
        ("", "1"),
        ("2027-02-30", "1"),
    ],
)
def test_days_outside_are_refused(client, alice, tables, samples, day, done):
    samples()
    item = run(tables, alice, TODAY - 4 * DAY)
    trip = TODAY - 3 * DAY
    tables.Break.objects.create(owner=alice, start=trip, end=trip)
    response = post(client, "check", id=item.pk, day=day, done=done)
    assert response.status_code == 400 and "abhaken".encode() in response.content
    assert not item.checkin_set.exists()


def test_influx_failure_keeps_the_buttons(client, alice, tables, site):
    run(tables, alice)
    site.side_effect = httpx.ConnectError("private-marker")
    page = client.get(PATH)
    assert page.status_code == 200 and b"private-marker" not in page.content
    assert "Heute geschafft" in page.content.decode()
    assert "Abhaken geht trotzdem" in page.content.decode()
    assert site.call_count == 1


def test_finished_experiment_waits_for_influx(client, alice, tables, site, today):
    run(tables, alice)
    today(START + 60 * DAY)
    site.side_effect = httpx.ReadTimeout("slow")
    text = client.get(PATH).content.decode()
    assert "darum fehlt die Auswertung" in text and "Behalten" in text


def test_accounts_are_separate_and_csrf_is_required(
    browser, tables, samples, settings, django_user_model, today
):
    settings.HEALTH_ACCOUNTS = {
        **settings.HEALTH_ACCOUNTS,
        "bob": {"bucket": "other", "token": "fake"},
    }
    samples()
    alice, bob = [
        django_user_model.objects.create_user(username=name)
        for name in ("alice", "bob")
    ]
    mine = run(tables, alice, title="Private title")
    old = run(tables, alice, date(2027, 1, 1), end=date(2027, 2, 1), kept=True)
    trip = tables.Break.objects.create(owner=alice, start=date(2027, 1, 1))
    tables.WeightLimit.objects.create(owner=alice, base=61, action="Private action")
    browser.force_login(bob)
    page = browser.get(PATH, {"bearbeiten": mine.pk})
    assert page.status_code == 200 and "no-store" in page["Cache-Control"]
    assert b"Private" not in page.content and page.context["saved"] is None
    assert browser.get(f"{PATH}{old.pk}/").status_code == 404
    token = login_fields(page)["csrfmiddlewaretoken"]
    for action in ("save", "start", "finish", "extend", "up", "delete"):
        fields = {
            "action": action,
            "id": mine.pk,
            "title": "Taken",
            "days": "84",
            "kept": "1",
        }
        assert browser.post(PATH, fields).status_code == 403
        fields["csrfmiddlewaretoken"] = token
        foreign = browser.post(PATH, fields)
        unknown = browser.post(PATH, dict(fields, id=999))
        assert foreign.status_code == unknown.status_code == 400
        assert foreign.context["notice"] == unknown.context["notice"]
    for fields in (
        {"action": "check", "id": mine.pk, "day": TODAY, "done": "1"},
        {"action": "remove_break", "id": trip.pk},
        {"action": "resume"},
        {"action": "limit", "base": "90", "margin": "2"},
    ):
        browser.post(PATH, dict(fields, csrfmiddlewaretoken=token))
    mine.refresh_from_db()
    assert (mine.title, mine.end, mine.days) == ("Private title", None, 56)
    assert not mine.checkin_set.exists()
    assert tables.Break.objects.get().end is None
    assert tables.WeightLimit.objects.get(owner=alice).base == 61


def test_old_page_does_not_tick_the_next_experiment(client, alice, tables, samples):
    samples()
    old = run(tables, alice, TODAY - 9 * DAY, end=TODAY, kept=True)
    new = run(tables, alice, TODAY)
    assert post(client, "check", id=old.pk, day=TODAY, done="1").status_code == 400
    assert not tables.CheckIn.objects.exists()
    page = client.get(PATH).content.decode()
    assert page.count(f'name="id" value="{new.pk}"') >= 2
    # The new start cannot move into the time of the old one.
    fields = {"title": "x", "days": "56"}
    start = TODAY - DAY
    assert post(client, "save", id=new.pk, start=start, **fields).status_code == 400
    assert post(client, "save", id=new.pk, start=TODAY, **fields).status_code == 302


def test_continue_in_the_list_keeps_other_breaks(client, alice, tables, site):
    create = tables.Break.objects.create
    running = create(owner=alice, start=TODAY - 5 * DAY)
    planned = create(owner=alice, start=TODAY, end=TODAY + 5 * DAY)
    assert post(client, "resume", id=running.pk).status_code == 302
    running.refresh_from_db()
    planned.refresh_from_db()
    assert running.end == TODAY - DAY and planned.end == TODAY + 5 * DAY
    assert post(client, "resume").status_code == 302
    assert tables.Break.objects.get() == running


def test_only_one_experiment_runs(client, alice, tables, samples):
    samples()
    run(tables, alice)
    second = run(tables, alice, None)
    response = post(client, "start", id=second.pk)
    assert response.status_code == 400
    assert "schon ein Versuch" in response.content.decode()
    with pytest.raises(IntegrityError), transaction.atomic():
        run(tables, alice)
    second.refresh_from_db()
    assert second.start is None


def test_last_day_evaluation_and_extension(client, alice, tables, samples, today):
    samples()
    item = run(tables, alice, days=28)
    last = START + 27 * DAY
    today(last)
    assert b"Heute geschafft" in client.get(PATH).content
    today(last + DAY)
    page = client.get(PATH)
    assert b"Heute geschafft" not in page.content
    assert page.context["active"]["finished"] and page.context["active"]["late"]
    # The last days can still be filled in, the day after cannot.
    assert post(client, "check", id=item.pk, day=last, done="1").status_code == 302
    assert (
        post(client, "check", id=item.pk, day=last + DAY, done="1").status_code == 400
    )
    for _ in range(2):
        assert post(client, "extend", id=item.pk, days="56").status_code == 302
        item.refresh_from_db()
        assert item.days == 56
    assert b"Heute geschafft" in client.get(PATH).content
    today(START + 70 * DAY)
    assert not client.get(PATH).context["active"]["late"]
    post(client, "finish", id=item.pk, kept="0")
    item.refresh_from_db()
    assert item.end == START + 55 * DAY and item.kept is False
    assert "Gerade läuft kein Versuch" in client.get(PATH).content.decode()
    item.days, item.end = 364, None
    item.save()
    assert post(client, "extend", id=item.pk, days="392").status_code == 400


@pytest.mark.parametrize(
    "prior,during,ticks,first,word,text",
    [
        (0.0, -0.3, 56, 56, "wirkt", "langsamer gestiegen"),
        (0.3, 0.0, 56, 56, "kein Urteil", "um 1,3 kg pro Monat gestiegen"),
        (-0.3, 0.0, 56, 56, "kein Urteil", "um 1,3 kg pro Monat gesunken"),
        (0.0, 0.0, 56, 56, "wirkt nicht", "unwahrscheinlich"),
        (0.0, -0.1, 56, 56, "nicht erkennbar", "messen lässt"),
        (0.3, 0.0, 39, 56, "nicht erkennbar", "Zu selten umgesetzt"),
        (0.3, 0.0, 56, 14, "nicht erkennbar", "Zu wenige Messungen davor"),
    ],
)
def test_verdicts(
    client, alice, tables, samples, today, prior, during, ticks, first, word, text
):
    wobble = 0.8 if text == "messen lässt" else 0.4
    weights = line(START - first * DAY, first, 80, prior, wobble) | line(
        START, 56, 80, during, wobble
    )
    samples(weights, [START - 7 * DAY, START, START + 7 * DAY])
    item = run(tables, alice, ticks=every_day(START, ticks))
    today(START + 56 * DAY)
    page = client.get(PATH)
    assert page.context["active"]["result"]["word"] == word
    assert text in page.content.decode()
    # The result is recalculated from the same planned end after the decision.
    today(START + 200 * DAY)
    post(client, "finish", id=item.pk, kept="1")
    later = client.get(f"{PATH}{item.pk}/")
    assert later.status_code == 200
    assert later.context["result"] == page.context["active"]["result"]
    assert client.post(f"{PATH}{item.pk}/").status_code == 405


def test_unsteady_start_explains_and_shows_no_numbers(
    client, alice, tables, samples, today
):
    # Flat for seven weeks, two kilos more in the last one, then slowly back.
    weights = line(START - 56 * DAY, 49, 80, 0) | line(START - 7 * DAY, 7, 82, 0)
    samples(weights | line(START, 56, 82, -0.25))
    run(tables, alice, ticks=every_day(START, 56))
    today(START + 56 * DAY)
    page = client.get(PATH)
    result = page.context["active"]["result"]
    assert result["word"] == "kein Urteil" and "range" not in result
    text = page.content.decode()
    assert "passt" in result["hint"] and '<a href="/versuche/#gewicht">' in text
    assert ">wirkt" not in text


def test_rise_only_in_the_last_week(client, alice, tables, samples, today):
    weights = line(START - 28 * DAY, 28, 80, 0)
    # A higher first half keeps the line flat although the last week is higher.
    weights |= line(START - 56 * DAY, 28, 81.2, 0) | line(START - 7 * DAY, 7, 81.6, 0)
    samples(weights | line(START, 56, 81.6, -0.25))
    run(tables, alice, ticks=every_day(START, 56))
    today(START + 56 * DAY)
    result = client.get(PATH).context["active"]["result"]
    assert result["word"] == "kein Urteil"
    assert "In der Woche vor dem Start lag dein Gewicht 1,0 kg über" in result["text"]


def test_result_names_the_previous_experiment(client, alice, tables, samples, today):
    samples(line(START - 60 * DAY, 120, 80, 0))
    run(
        tables,
        alice,
        START - 40 * DAY,
        title="Earlier",
        end=START - 10 * DAY,
        kept=True,
    )
    run(tables, alice, days=28, ticks=every_day(START, 28))
    today(START + 28 * DAY)
    result = client.get(PATH).context["active"]["result"]
    assert result["compared"] == (START - 33 * DAY, START - DAY)
    assert result["other"] == "Earlier" and result["short"]


def test_break_hides_days_everywhere(client, alice, tables, samples):
    samples(line(TODAY - 60 * DAY, 61, 80, 0))
    run(tables, alice, ticks=every_day(START, 20))
    assert post(client, "pause", start=TODAY - 2 * DAY, end="").status_code == 302
    page = client.get(PATH)
    active = page.context["active"]
    # 21 days before the break count, 20 of them have a tick.
    assert active["tally"][:2] == (20, 21)
    assert active["off"] == TODAY - 2 * DAY
    assert b"Heute geschafft</button>" not in page.content
    assert "off" in page.context["weight"]["kinds"]
    assert post(client, "pause", start=TODAY).status_code == 400
    assert post(client, "resume").status_code == 302
    assert tables.Break.objects.get().end == TODAY - DAY
    assert b"Heute geschafft</button>" in client.get(PATH).content
    pk = tables.Break.objects.get().pk
    assert post(client, "remove_break", id=pk).status_code == 302
    assert not tables.Break.objects.exists()


@pytest.mark.parametrize(
    "first,last,valid",
    [
        (TODAY - 9 * DAY, TODAY - 3 * DAY, True),
        (TODAY + 5 * DAY, TODAY + 9 * DAY, True),
        (TODAY, TODAY - DAY, False),
        (TODAY + DAY, "", False),
        ("", "", False),
    ],
)
def test_break_dates(client, alice, tables, samples, first, last, valid):
    samples()
    response = post(client, "pause", start=first, end=last)
    assert response.status_code == (302 if valid else 400)
    assert tables.Break.objects.exists() == valid


def test_limit_warns_only_above(client, alice, tables, samples):
    week = {TODAY - i * DAY: 80.0 for i in range(3)}
    samples(week)
    for base in ("19", "abc", "NaN", "401", ""):
        assert post(client, "limit", base=base, margin="2").status_code == 400
    assert not tables.WeightLimit.objects.exists()
    fields = {"margin": "2,0", "action_text": "Own words"}
    assert post(client, "limit", base="78,0", **fields).url == PATH + "#gewicht"
    page = client.get(PATH)
    assert b"Own words</b>" not in page.content
    assert page.context["weight"]["below"] == "0,0"
    post(client, "limit", base="77.5", **fields)
    assert tables.WeightLimit.objects.get().base == Decimal("77.5")
    page = client.get(PATH)
    assert page.context["weight"]["over"] == "0,5"
    assert b"Own words</b>" in page.content and b'value="77,5"' in page.content
    # 79.75 is shown as 79.8, so the page must also call it above 79.7.
    samples({TODAY - i * DAY: 79.75 for i in range(3)})
    post(client, "limit", base="77,7", **fields)
    weight = client.get(PATH).context["weight"]
    assert (weight["average"], weight["over"]) == ("79,8", "0,1")
    samples({TODAY - i * DAY: 90.0 for i in range(2)})
    assert "over" not in client.get(PATH).context["weight"]


def test_weekly_target_counts_workouts(client, alice, tables, samples):
    # Blocks from the start: 3, 1, 3 and the running one with 2 workouts.
    offsets = (0, 2, 6, 7, 14, 16, 18, 21, 23)
    samples(workouts=[START + i * DAY for i in offsets])
    item = run(tables, alice, weekly=3)
    page = client.get(PATH)
    active = page.context["active"]
    assert active["tally"][:2] == (2, 3)
    assert active["block"] == {
        "count": 2,
        "end": START + 27 * DAY,
        "off": False,
        "percent": 66,
    }
    assert b"Heute geschafft" not in page.content
    assert post(client, "check", id=item.pk, day=TODAY, done="1").status_code == 400
    trip = START + 8 * DAY
    tables.Break.objects.create(owner=alice, start=trip, end=trip)
    active = client.get(PATH).context["active"]
    assert active["tally"][:2] == (2, 2)
    # A break in the running block removes its target, also after the break.
    trip = START + 22 * DAY
    tables.Break.objects.create(owner=alice, start=trip, end=trip)
    page = client.get(PATH)
    assert page.context["active"]["block"]["off"]
    assert "zählt wegen einer Pause nicht" in page.content.decode()


def test_strength_target_counts_only_strength(client, alice, tables, samples, today):
    calls = samples(workouts=[START + i * DAY for i in (0, 2, 7, 9, 22)])
    names = ["Running", "Traditional Strength Training", "Functional Strength Training"]
    names += ["Krafttraining", "Cycling"]
    samples.rename(names)
    item = run(tables, alice, weekly=2, strength=True)
    page = client.get(PATH)
    assert page.context["active"]["tally"][:2] == (1, 3)
    assert page.context["active"]["block"]["count"] == 0
    assert "aus deinen Krafttrainings gezählt" in page.content.decode()
    today(START + 56 * DAY)
    text = client.get(PATH).content.decode()
    assert "Krafttrainings pro Woche: davor 0,0, im Versuch 0,4" in text
    today(TODAY)
    item.strength = None
    item.save()
    active = client.get(PATH).context["active"]
    assert active["tally"][:2] == (2, 3) and active["block"]["count"] == 1
    assert calls


def test_step_goal_counts_by_itself_and_a_tap_overrides(client, alice, tables, samples):
    steps = {START + i * DAY: 9000 for i in range(21)}
    steps |= {TODAY - 2 * DAY: 7999, TODAY - DAY: 8000, TODAY: 3210}
    del steps[TODAY - 4 * DAY]
    calls = samples(steps=steps)
    item = run(tables, alice, steps=8000)

    def view():
        page = client.get(PATH)
        active = page.context["active"]
        return page.content.decode(), active, [d["state"] for d in active["week"]]

    html, active, states = view()
    assert states == ["done", "done", "none", "done", "missed", "done", "open"]
    # Today does not count yet, the day without data never does.
    assert active["tally"] == (21, 22, 1)
    assert "3.210 von 8.000" in html and "1 Tag ohne Daten" in html
    assert "keine Daten" in html and "7.999 Schritte" in html

    def tap(index):
        day = view()[1]["week"][index]
        calls.clear()
        assert (
            post(client, "check", id=item.pk, day=day["day"], done=day["next"])
        ).status_code == 302
        assert not calls  # Ticking never waits for InfluxDB.
        html, active, states = view()
        return states[index], active["week"][index]["hand"]

    # Missed: one tap overrides, the next one goes back to the counted steps.
    assert tap(4) == ("done", True) and "geschafft, von Hand" in view()[0]
    assert tap(4) == ("missed", False)
    assert tap(5) == ("missed", True)
    assert tap(5) == ("done", False)
    # Without data both answers are possible.
    assert [tap(2) for _ in range(3)] == [
        ("done", True),
        ("missed", True),
        ("none", False),
    ]
    samples(steps=steps | {TODAY: 8000})
    html, active, states = view()
    assert states[-1] == "done" and active["tally"] == (22, 23, 1)
    assert "Heute geschafft, 8.000 Schritte" in html


def test_step_goal_without_influx_or_data(client, alice, tables, samples, monkeypatch):
    samples()
    item = run(tables, alice, steps=8000)
    page = client.get(PATH)
    assert page.context["active"]["tally"] == (0, 0, 23)
    assert "Für heute gibt es noch keine Daten" in page.content.decode()

    def offline(*args):
        raise httpx.ConnectError("synthetic")

    monkeypatch.setattr(data, "query", offline)
    page = client.get(PATH)
    assert "Die Schritte sind gerade nicht abrufbar" in page.content.decode()
    assert "tally" not in page.context["active"]
    assert post(client, "check", id=item.pk, day=TODAY, done="1").status_code == 302


@pytest.mark.parametrize(
    "missing,reason", [(0, "wirkt"), (16, "wirkt"), (17, "Zu wenige Schrittdaten")]
)
def test_missing_steps_are_not_misses(
    client, alice, tables, samples, today, missing, reason
):
    weights = line(START - 60 * DAY, 60, 80, 0)
    weights |= line(START, 56, 80, -0.4)
    steps = {START + i * DAY: 9000 for i in range(missing, 56)}
    samples(weights, steps=steps)
    item = run(tables, alice, steps=8000)
    today(START + 56 * DAY)
    result = client.get(PATH).context["active"]["result"]
    assert reason in (result["word"], result["text"][: len(reason)])
    assert post(client, "finish", id=item.pk, kept="1").status_code == 302
    page = client.get(f"{PATH}{item.pk}/")
    assert page.context["tally"] == (56 - missing, 56 - missing, missing)
    assert ("ohne Daten" in page.content.decode()) == bool(missing)


def test_step_goal_form(client, alice, tables, samples):
    samples()
    idea = client.get(PATH, {"idee": "schritte"})
    assert idea.context["form"]["steps"].value() == 8000
    fields = {"title": "Walk", "days": "56"}
    for bad in ({"steps": "8"}, {"steps": "x"}, {"steps": "9000", "weekly": "3"}):
        assert post(client, "save", **fields, **bad).status_code == 400
    fields["strength"] = "True"  # Means nothing without a weekly target.
    assert post(client, "save", steps="10.000", **fields).status_code == 302
    assert tables.Experiment.objects.get().strength is None
    assert tables.Experiment.objects.get().steps == 10_000


def test_templates_and_editing(client, alice, tables, samples):
    samples()
    for key, idea in experiments.IDEAS.items():
        page = client.get(PATH, {"idee": key})
        form = page.context["form"]
        assert page.context["form_open"] and form["title"].value() == idea["title"]
        fields = {
            name: form[name].value() or ""
            for name in ("title", "what", "weekly", "strength")
        }
        assert post(client, "save", days="56", **fields).status_code == 302
    assert tables.Experiment.objects.get(title__startswith="Dreimal").weekly == 3
    strength = tables.Experiment.objects.get(title="Zweimal Kraft")
    assert (strength.weekly, strength.strength) == (2, True)
    form = client.get(PATH, {"bearbeiten": strength.pk}).context["form"]
    assert '<option value="True" selected>' in str(form["strength"])
    assert tables.Experiment.objects.filter(strength=True).count() == 1
    assert client.get(PATH, {"idee": "other"}).context["form"]["title"].value() is None
    planned = tables.Experiment.objects.first()
    page = client.get(PATH, {"bearbeiten": planned.pk})
    assert (
        page.context["editing"] == planned
        and "start" not in page.context["form"].fields
    )
    planned.start = START
    planned.save()
    form = client.get(PATH, {"bearbeiten": planned.pk}).context["form"]
    assert form["start"].value() == START
    for bad in ({"start": TODAY + DAY}, {"title": ""}, {"days": "30"}, {"weekly": "8"}):
        fields = {"title": "x", "days": "56", "start": START} | bad
        response = post(client, "save", id=planned.pk, **fields)
        assert response.status_code == 400 and response.context["editing"] == planned
    planned.checkin_set.create(day=TODAY, done=True)
    form = client.get(PATH, {"bearbeiten": planned.pk}).context["form"]
    assert "start" not in form.fields
    assert client.get(PATH, {"bearbeiten": "x"}).status_code == 200
    assert post(client, "unknown").status_code == 400


def test_explanations_before_and_during_an_experiment(client, alice, tables, samples):
    samples()
    text = client.get(PATH).content.decode()
    for idea in experiments.IDEAS.values():
        assert idea["why"] in text and idea["expect"] in text and idea["sure"] in text
        for _, url in idea["sources"]:
            assert f'<a href="{url}" rel="noreferrer">' in text
    assert "Immer nur eine" not in text and "ein kleines Paket" in text

    alcohol, sleep = (experiments.IDEAS[key] for key in ("alkohol", "schlaf"))
    # Reached by the name or the wording, both can be adapted.
    run(tables, alice, title=alcohol["title"], what="Nur am Wochenende.")
    tables.Experiment.objects.create(owner=alice, title="Um zehn", what=sleep["what"])
    tables.Experiment.objects.create(owner=alice, title="Own", what="Own")
    page = client.get(PATH, {"bearbeiten": 0})
    assert page.context["active"]["idea"] is alcohol
    assert [idea for _, idea in page.context["queue"]] == [sleep, None]
    chosen = client.get(PATH, {"idee": "paket"}).content.decode()
    assert experiments.IDEAS["paket"]["why"] in chosen
    assert experiments.IDEAS["training"]["why"] not in chosen
    assert client.get(PATH, {"idee": ""}).context["form_open"]


def test_chart_line_stops_at_a_gap(client, alice, samples):
    # After the gap the first two days have no average yet.
    weights = line(TODAY - 40 * DAY, 10, 80, 0) | line(TODAY - 9 * DAY, 10, 80, 0)
    samples(weights)
    plot = client.get(PATH).context["weight"]["plot"]
    assert len(plot["paths"]) == 2 and len(plot["dots"]) == 20


def test_chart_spans_are_clipped_to_the_axis():
    marks = [charts.Mark(START, 80, ""), charts.Mark(START + 10 * DAY, 81, "")]
    plot = charts.chart(
        marks,
        START,
        START + 10 * DAY,
        "kg",
        spans=[
            ("off", START - 20 * DAY, START),
            ("off", START + 5 * DAY, START + 5 * DAY),
            ("off", START - 9 * DAY, START - 2 * DAY),
        ],
    )
    assert plot["spans"] == [("off", "0.000", "5.000"), ("off", "45.000", "10.000")]


def test_migrations_match_the_models(tables):
    from django.db.migrations.autodetector import MigrationAutodetector
    from django.db.migrations.loader import MigrationLoader
    from django.db.migrations.state import ProjectState
    from django.apps import apps

    loader = MigrationLoader(None)
    changes = MigrationAutodetector(
        loader.project_state(), ProjectState.from_apps(apps)
    ).changes(graph=loader.graph, trim_to_apps={"health_site"})
    assert "health_site" not in changes


def test_rounded_copies_do_not_shift_the_daily_mean(monkeypatch):
    rows = [
        {"_time": f"{TODAY}T{time}:00Z", "metric": "weight_body_mass", "_value": kg}
        for time, kg in (("06:00", "80.02"), ("06:00", "80"), ("20:00", "83.01"))
    ]
    monkeypatch.setattr(data, "history", lambda *args: rows)
    loaded = experiments.load("alice", {}, TODAY, TODAY, workouts=False, steps=False)
    assert loaded and loaded.daily == {TODAY: pytest.approx(81.51)}


def test_saving_twice_plans_one_experiment(client, alice, tables, samples):
    samples()
    fields = {"title": "Example", "what": "Walk", "days": "56"}
    for _ in range(2):
        assert post(client, "save", **fields).status_code == 302
    assert tables.Experiment.objects.count() == 1
    # Planning it again after something else is a decision, in any order.
    post(client, "save", **{**fields, "days": "84"})
    post(client, "up", id=tables.Experiment.objects.get(days=84).pk)
    post(client, "save", **fields)
    assert [e.days for e in tables.Experiment.objects.order_by("position")] == [
        84,
        56,
        56,
    ]


# Two taps in a row reach the server at the same time. A file is needed because
# an in-memory database has no locks between connections.
TWO_TAPS = """
import django, threading
django.setup()
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.test import Client
from graphyard.health_site import experiments
from graphyard.health_site.models import CheckIn, Experiment

call_command("migrate", verbosity=0)
owner = get_user_model().objects.create_user("alice")
today = experiments.current_day()
start = today - timedelta(days=9)
item = Experiment.objects.create(owner=owner, title="Example", start=start)
clients = [Client(), Client()]
for client in clients:
    client.force_login(owner)
both_read = threading.Barrier(2)
own = experiments.own

def slow(*args):
    found = own(*args)
    try:
        both_read.wait(timeout=0.5)
    except threading.BrokenBarrierError:
        pass
    return found

experiments.own = slow

def tap(i):
    day = today - timedelta(days=i)
    fields = {"action": "check", "id": item.pk, "day": day, "done": "1"}
    return clients[i].post("/versuche/", fields, secure=True).status_code

with ThreadPoolExecutor(2) as pool:
    print(*pool.map(tap, range(2)), CheckIn.objects.count())
"""


def test_two_quick_taps_are_both_saved(tmp_path):
    env = {
        **os.environ,
        "DJANGO_SETTINGS_MODULE": "graphyard.health_site.settings",
        "HEALTH_SECRET_KEY": "test-key",
        "HEALTH_HOST": "testserver",
        "HEALTH_ORG": "example",
        "HEALTH_ACCOUNTS": '{"alice": {"bucket": "private", "token": "fixture"}}',
        "HEALTH_DATABASE": str(tmp_path / "db.sqlite3"),
    }
    result = subprocess.run(
        [sys.executable, "-c", TWO_TAPS],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.stdout.split() == ["302", "302", "2"], result.stderr


@pytest.mark.parametrize("fields", [{}, {"weekly": 2}])
def test_an_experiment_without_a_counted_day_is_not_called_too_rare(
    client, alice, tables, samples, fields
):
    samples()
    item = run(tables, alice, start=TODAY, end=TODAY, kept=False, **fields)
    page = client.get(f"{PATH}{item.pk}/").content.decode()
    assert "0 von 0" in page
    assert "Noch kein Tag und keine volle Woche zählt" in page
    assert "Zu selten umgesetzt" not in page
