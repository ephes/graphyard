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

    django.setup()
    from django.contrib.auth import get_user_model
    from django.core.management import call_command
    from django.test import Client

    from graphyard.health_site import dashboard, data

    call_command("migrate", verbosity=0, interactive=False)
    client = Client()
    client.force_login(get_user_model().objects.create_user(username="preview"))
    today = datetime.now(ZoneInfo("Europe/Berlin")).date()
    rng = random.Random(17)
    body, workouts = [], []
    for age in reversed(range(4383)):
        day = today - timedelta(days=age)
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
    fixtures = {data.BODY: body, data.WORKOUTS: workouts[::-1]}
    result = {}
    with patch.object(
        data,
        "query",
        side_effect=lambda client, account, pipeline, start, end: (
            row
            for row in fixtures[pipeline]
            if start <= data.local(row["_time"]).date() <= end
        ),
    ):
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
            result[key] = response.content.decode()
    return result


def screenshots(output: Path, html: dict[str, str]) -> None:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as driver:
        browser = driver.chromium.launch()
        for width in (390, 1280):
            page = browser.new_page(
                viewport={"width": width, "height": 900}, has_touch=width == 390
            )
            page.route("**/*", lambda route: route.abort())
            for key, content in html.items():
                page.set_content(content)
                assert page.evaluate(
                    "document.documentElement.scrollWidth <= innerWidth"
                ), key
                page.screenshot(path=output / f"{key}-{width}.png", full_page=True)
                if key == "goals":
                    continue
                plot = page.locator(".plot").first
                if width == 390:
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
