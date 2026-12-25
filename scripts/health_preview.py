"""Render only synthetic health pages via Django's in-process client."""

import argparse
import json
import math
import os
import random
import secrets
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo


def experiment_pages(client, user, today, fixtures) -> dict[str, str]:
    """Every state of the experiments page. Seeds are picked to show each result."""
    from graphyard.health_site.ideas import IDEAS
    from graphyard.health_site.models import Break, Experiment, WeightLimit

    result = {}
    day = timedelta(days=1)

    def shoot(key, age=23, days=56, slopes=(0.12, 0.0), seed=11, limit=None, **more):
        start = today - age * day
        rng = random.Random(seed)
        water = 0.0
        for rows in ("body", "workouts", "daily"):
            fixtures[rows][:] = []
        for offset in range(-more.get("history", 70), age + 1):
            when = start + offset * day
            water = 0.6 * water + rng.gauss(0, 0.34)
            level = 74.6 + slopes[offset > 0] * offset / 7
            if rng.random() > 0.12:
                fixtures["body"].append(
                    {
                        "_time": f"{when}T06:00:00Z",
                        "metric": "weight_body_mass",
                        "_value": str(level + water + rng.gauss(0, 0.4)),
                    }
                )
            if offset not in (age - 4, age - 11):
                walked = 2310 if offset == age else rng.randrange(6500, 12500)
                fixtures["daily"].append(
                    {
                        "_time": f"{when}T12:00:00Z",
                        "metric": "step_count",
                        "_value": str(walked),
                    }
                )
            if when.weekday() in (1, 3, 5):
                fixtures["workouts"].insert(
                    0,
                    {
                        "_time": f"{when}T09:30:00Z",
                        "name": "Traditional Strength Training"
                        if when.weekday() == 3
                        else "Running",
                        "duration": "1800",
                    },
                )
        for model in (Experiment, Break, WeightLimit):
            model.objects.filter(owner=user).delete()

        def add(title, what="", **fields):
            return Experiment.objects.create(
                owner=user, title=title, what=what, **fields
            )

        if more.get("running", True):
            idea = IDEAS[more.get("idea", "eiweiss")]
            current = add(
                idea["title"],
                idea["what"],
                start=start,
                days=days,
                weekly=more.get("weekly"),
                strength=more.get("strength"),
                steps=more.get("steps"),
            )
            if current.steps:
                current.checkin_set.create(day=today - 2 * day, done=True)
            elif not current.weekly:
                for i in range(min(age + more.get("ticked", 0), days)):
                    current.checkin_set.create(
                        day=start + i * day, done=i % more.get("miss", 6) != 3
                    )
            past = add(
                "Wasser statt Saft",
                start=start - 130 * day,
                end=start - 75 * day,
                kept=True,
            )
            for i in range(47):
                past.checkin_set.create(day=past.start + i * day, done=True)
            if more.get("query") == "past":
                more["path"] = f"{past.pk}/"
            elif more.get("query") == "edit":
                more["path"] = f"?bearbeiten={current.pk}"
        if more.get("planned", True):
            add(
                "Eine feste Mahlzeit",
                "Mittags immer eines von drei leichten Essen, die vorher feststehen.",
                position=1,
            )
            add("Mehr Schritte", "Nach dem Abendessen 15 Minuten gehen.", position=2)
        if limit:
            WeightLimit.objects.create(
                owner=user, base=limit - 2, margin=2, action="Zwei Wochen Tagebuch."
            )
        if more.get("off"):
            Break.objects.create(
                owner=user, start=today - 30 * day, end=today - 27 * day
            )
            Break.objects.create(owner=user, start=today - 2 * day)
        response = client.get("/versuche/" + more.get("path", ""), secure=True)
        assert response.status_code == 200, key
        text = response.content.decode()
        assert more.get("shows", "") in text, (key, more["shows"])
        result["experiments-" + key] = text

    shoot("open", limit=77, shows="Heute geschafft</button>")
    shoot("done", limit=77, ticked=1, shows="✓ Heute geschafft")
    shoot("break", limit=77, off=True, shows="Diese Tage zählen nicht")
    shoot("weekly", weekly=3, shows="automatisch aus deinen Trainings")
    strength = {"idea": "kraft", "weekly": 2, "strength": True}
    shoot("strength", **strength, shows="automatisch aus deinen Krafttrainings")
    shoot(
        "steps",
        idea="schritte",
        steps=8000,
        shows="automatisch aus Apple Health gezählt",
    )
    shoot("limit", slopes=(0.2, 0.35), limit=75, shows="Zeit zum Gegensteuern")
    shoot("edit", query="edit", shows="Mit allen Häkchen löschen")
    ended = {"age": 56, "limit": 78}
    shoot("works", slopes=(0.0, -0.3), seed=6, **ended, shows=">wirkt<")
    shoot("unclear", slopes=(0.05, -0.05), seed=4, **ended, shows=">nicht erkennbar<")
    # A steep rise that ends by itself. Without the rule this would read "wirkt".
    shoot("unsteady", slopes=(0.4, 0.0), seed=6, **ended, shows=">kein Urteil<")
    shoot("no-effect", slopes=(0.05, 0.08), seed=7, **ended, shows=">wirkt nicht<")
    shoot("steps-result", steps=7000, **ended, shows="ohne Daten")
    shoot("short", miss=4, age=30, days=28, shows="Weniger als sieben Wochen")
    shoot("past", query="past", age=2, history=200, shows="Alle Versuche")
    shoot("template", path="?idee=training", shows="Dreimal Training")
    shoot("templates", path="?idee=", shows="Vorlage übernehmen")
    first = {"running": False, "planned": False, "age": 8, "history": 4}
    shoot("first-visit", **first, shows="Gerade läuft kein Versuch")
    with patch.dict(fixtures, {"offline": True}):
        shoot("offline", shows="Abhaken geht trotzdem")
    return result


def pages() -> dict[str, str]:
    os.environ.update(
        DJANGO_SETTINGS_MODULE="graphyard.health_site.settings",
        HEALTH_DATABASE=":memory:",
        HEALTH_ACCOUNTS=json.dumps({"preview": {"token": "fake", "bucket": "demo"}}),
        HEALTH_HOST="testserver",
        HEALTH_ORG="demo",
        HEALTH_SECRET_KEY=secrets.token_urlsafe(),
    )
    import django
    import httpx

    django.setup()
    from django.contrib.auth import get_user_model
    from django.core.management import call_command
    from django.test import Client

    from graphyard.health_site import dashboard, data

    call_command("migrate", verbosity=0, interactive=False)
    client = Client()
    user = get_user_model().objects.create_user(username="preview")
    client.force_login(user)
    today = datetime.now(ZoneInfo("Europe/Berlin")).date()
    rng = random.Random(17)
    body, workouts, everyday = [], [], []
    for age in reversed(range(4383)):
        day = today - timedelta(days=age)
        if age not in (3, 9) and not 200 < age < 215:
            night = 432 + 40 * math.sin(age / 90) + rng.gauss(0, 45)
            walked = 7800 + 1500 * math.sin(age / 130) + rng.gauss(0, 2600)
            for metric, value in (
                ("sleep_duration", round(night)),
                ("step_count", 2310 if age == 0 else max(400, round(walked))),
            ):
                everyday.append(
                    {
                        "_time": f"{day}T12:00:00Z",
                        "_value": str(value),
                        "metric": metric,
                    }
                )
        if 1100 < age < 1310 or 32 < age < 45:
            continue
        if rng.random() > 0.14:
            kg = 74 + 3 * math.sin(age / 223) + math.sin(age / 20) + rng.gauss(0, 0.55)
            percent = 20 + 2 * math.sin(age / 223)
            for metric, value in (
                ("weight_body_mass", kg),
                ("body_fat_percentage", percent),
                ("lean_body_mass", kg * (1 - percent / 100)),
                ("body_mass_index", kg / 1.8**2),
            ):
                body.append(
                    {
                        "_time": f"{day}T06:00:00Z",
                        "_value": str(value),
                        "metric": metric,
                    }
                )
        if day.weekday() in (1, 3, 5, 6) and rng.random() > 0.15:
            name = {3: "Traditional Strength Training", 6: "Cycling"}.get(
                day.weekday(), "Running"
            )
            duration = rng.randrange(1200, 4800)
            kmh = (22 if name == "Cycling" else 10) - age / 2200 + rng.gauss(0, 0.6)
            record = (
                {}
                if name == "Traditional Strength Training"
                else {"distance": {"qty": kmh * duration / 3600, "units": "km"}}
            )
            workouts.append(
                {
                    "_time": f"{day}T09:30:00Z",
                    "name": name,
                    "duration": str(duration),
                    "record_chunks": "1",
                    "record_0": json.dumps(record),
                }
            )
    fixtures = {
        "body": body,
        "workouts": workouts[::-1],
        "daily": everyday,
        "offline": False,
    }
    names = {data.BODY: "body", data.WORKOUTS: "workouts", data.DAILY: "daily"}

    def query(client, account, pipeline, start, end):
        if fixtures["offline"]:
            raise httpx.ConnectError("synthetic")
        for row in fixtures[names[pipeline]]:
            if start <= data.local(row["_time"]).date() <= end:
                yield row

    result = {}
    with patch.object(data, "query", query):
        assert (
            client.post(
                "/ziele/",
                {
                    "sport": dashboard.sport_key("Running"),
                    "kind": "month",
                    "target": "60",
                },
                secure=True,
            ).status_code
            == 302
        )
        for key, path in {
            "goals": "/ziele/",
            "cycling": "/training/?range=5y&sport=" + dashboard.sport_key("Cycling"),
            "overview": "/",
            "weight": "/gewicht/",
            "history": "/gewicht/?range=all",
            "daily": "/alltag/",
            "daily-history": "/alltag/?range=5y",
            "training": "/training/",
            "running": "/training/?range=90&sport=" + dashboard.sport_key("Running"),
            "strength": "/training/?sport="
            + dashboard.sport_key("Traditional Strength Training"),
        }.items():
            response = client.get(path, secure=True)
            assert response.status_code == 200
            if key == "goals":
                assert b"<progress" in response.content
            else:
                assert b'class="plot"' in response.content
            if key in {"training", "running"}:
                assert response.content.count(b'<line class="target"') == 1
                assert b'<polyline class="average"' in response.content
                assert (
                    "Ø pro Monat" if key == "training" else "Ø pro Woche"
                ) in response.content.decode()
            if key in {"overview", "weight", "history"}:
                assert (
                    b"Fettmasse" in response.content
                    and b"Fettfreie Masse" in response.content
                )
            if key == "daily":
                assert "keine Daten" in response.content.decode()
            result[key] = response.content.decode()
        everyday.clear()
        response = client.get("/", secure=True)
        assert "Keine Daten im Zeitraum" in response.content.decode()
        result["overview-without-daily"] = response.content.decode()
        result |= experiment_pages(client, user, today, fixtures)
    return result


def screenshots(output: Path, html: dict[str, str]) -> None:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as driver:
        browser = driver.chromium.launch()
        for width in (320, 390, 768, 1280):
            page = browser.new_page(
                viewport={"width": width, "height": 900}, has_touch=width < 768
            )
            page.route("**/*", lambda route: route.abort())
            for key, content in html.items():
                page.set_content(content)
                assert page.evaluate(
                    "document.documentElement.scrollWidth <= innerWidth"
                ), key
                page.screenshot(path=output / f"{key}-{width}.png", full_page=True)
                if key.startswith("experiments"):
                    page.evaluate(
                        "document.querySelectorAll('details').forEach(d => d.open = true)"
                    )
                    small = page.evaluate(
                        "[...document.querySelectorAll('main button, main .button, main input, main select')]"
                        ".filter(e => e.checkVisibility() && e.getBoundingClientRect().height < 44)"
                        ".map(e => e.outerHTML)"
                    )
                    assert not small, (key, small)
                    assert page.evaluate(
                        "document.documentElement.scrollWidth <= innerWidth"
                    ), key
                    page.screenshot(
                        path=output / f"{key}-{width}-offen.png", full_page=True
                    )
                if key in {"goals", "experiments-offline"}:
                    continue
                plot = page.locator(".plot").first
                if width < 768:
                    plot.tap()
                else:
                    plot.hover()
                assert plot.locator("output").inner_text()
            page.close()
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--screenshots", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    html = pages()
    for key, content in html.items():
        (args.output / f"{key}.html").write_text(content)
    if args.screenshots:
        screenshots(args.output, html)
