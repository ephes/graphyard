"""Private, recurring calendar goals. Only the server chooses the account."""

import re
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_DOWN
from math import fsum, isclose

import httpx
from django import forms
from django.http import HttpRequest, HttpResponse
from django.shortcuts import redirect, render

from . import data
from .charts import pace
from .dashboard import Workout, period_start, sport_key
from .sports import sport_label
from .training import DEFAULT_PACE, WEEK, band, bands, limits, uses_pace

KINDS = {
    "sessions": "Einheiten pro Woche",
    "week": "Kilometer pro Woche",
    "month": "Kilometer pro Monat",
    "year": "Kilometer pro Jahr",
}
for prefix, sport in [("pace", "Running"), ("speed", "Cycling")]:
    for i, label in enumerate(bands(sport)):
        unit = "Pace (min/km)" if prefix == "pace" else "Rad (km/h)"
        KINDS[f"{prefix}{i}"] = f"{unit} · {label} · pro Monat"


RUN_GOAL = {"sport": "Running", "kind": "running_average"}


def running_target(request: HttpRequest) -> int | None:
    from .models import TrainingGoal

    target = (
        TrainingGoal.objects.filter(owner=request.user, **RUN_GOAL)
        .values_list("target", flat=True)
        .first()
    )
    return int(target) if target is not None else None


def parse_pace(text: str) -> Decimal:
    if not re.fullmatch(r"[0-9]{1,2}:[0-5][0-9]", text):
        raise forms.ValidationError(
            "Pace in Minuten und Sekunden eingeben, z. B. 5:30."
        )
    minutes, seconds = text.split(":")
    return Decimal(60 * int(minutes) + int(seconds))


class RunningForm(forms.Form):
    running_pace = forms.CharField(label="Schneller als (min/km)", max_length=5)

    def clean_running_pace(self) -> Decimal:
        value = parse_pace(self.cleaned_data["running_pace"])
        if not 150 < value <= 900:
            raise forms.ValidationError(
                "Bitte einen Wert über 2:30 bis 15:00 eingeben."
            )
        return value


class GoalForm(forms.Form):
    sport = forms.ChoiceField(label="Sportart")
    kind = forms.ChoiceField(label="Ziel", choices=KINDS)
    target = forms.CharField(label="Zielwert", max_length=12)

    def __init__(self, names: list[str], *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.names = {sport_key(name): name for name in names}
        self.fields["sport"].choices = [
            (key, sport_label(name)) for key, name in self.names.items()
        ]

    def clean_sport(self) -> str:
        return self.names[self.cleaned_data["sport"]]

    def clean_target(self) -> Decimal:
        kind = self.cleaned_data.get("kind", "")
        name = self.cleaned_data.get("sport", "")
        text = self.cleaned_data["target"]
        if kind.startswith("pace"):
            if not uses_pace(name):
                raise forms.ValidationError("Pace gilt für Laufen, Gehen und Wandern.")
            value = parse_pace(text)
        else:
            if kind.startswith("speed") and limits(name) != limits("Cycling"):
                raise forms.ValidationError(
                    "Für dieses Ziel bitte eine Radsportart wählen."
                )
            if not re.fullmatch(r"[0-9]{1,6}([.,][0-9]{1,2})?", text):
                raise forms.ValidationError(
                    "Bitte eine Zahl mit maximal zwei Nachkommastellen eingeben."
                )
            value = Decimal(text.replace(",", "."))
        if value <= 0:
            raise forms.ValidationError("Bitte einen positiven Wert eingeben.")
        if kind == "sessions" and (value != int(value) or value > 100):
            raise forms.ValidationError("Bitte 1 bis 100 ganze Einheiten eingeben.")
        return value


def bounds(kind: str, today: date) -> tuple[date, date]:
    if kind in {"week", "sessions"}:
        start = period_start(today, False)
        return start, start + WEEK
    if kind == "year":
        return date(today.year, 1, 1), date(today.year + 1, 1, 1)
    return today.replace(day=1), (today.replace(day=1) + timedelta(days=32)).replace(
        day=1
    )


def number(value: float) -> str:
    return f"{value:.2f}".rstrip("0").rstrip(".").replace(".", ",")


def progress(kind: str, target: float, items: list[Workout], now: datetime) -> dict:
    start, stop = bounds(kind, now.date())
    rows = [
        w
        for w in items
        if start <= w.start.date() < stop and w.start.timestamp() <= now.timestamp()
    ]
    elapsed = (
        now - datetime.combine(start, datetime.min.time(), data.BERLIN)
    ).total_seconds() / ((stop - start).days * 86400)
    if kind.startswith(("pace", "speed")):
        fastest = max(
            (
                w.speed
                for w in rows
                if w.km and w.speed and band(w.name, w.km) == int(kind[-1])
            ),
            default=None,
        )
        if kind.startswith("pace"):
            actual = pace(3600 / fastest) if fastest else "–"
            goal = pace(target) + " min/km"
            ratio = target * (fastest or 0) / 3600
        else:
            actual = number(fastest) if fastest else "–"
            goal = number(target) + " km/h"
            ratio = (fastest or 0) / target
        status = "Offen"
        elapsed_mark = None
    else:
        value = (
            float(len(rows)) if kind == "sessions" else fsum(w.km or 0 for w in rows)
        )
        ratio = value / target
        actual, goal = number(value), number(target)
        if kind == "sessions":
            goal += " Einheit" if target == 1 else " Einheiten"
        else:
            goal += " km"
        elapsed_mark = int(elapsed * 100)
        status = (
            "Im Plan" if ratio >= elapsed or isclose(ratio, elapsed) else "Im Rückstand"
        )
    if isclose(ratio, 1):
        ratio = 1
    return {
        "actual": actual,
        "goal": goal,
        "percent": min(100, int(round(100 * ratio, 9))),
        "status": "Erreicht" if ratio >= 1 else status,
        "elapsed": int(elapsed * 100),
        "mark": elapsed_mark,
        "start": start,
        "end": stop - timedelta(days=1),
    }


def suggestions(items: list[Workout], today: date) -> dict[str, Decimal]:
    monday = period_start(today, False)
    recent = [w for w in items if monday - 8 * WEEK <= w.start.date() < monday]
    active = {period_start(w.start.date(), False) for w in recent}
    if len(active) < 4 or max(active) < monday - 2 * WEEK:
        return {}
    result = {}
    if 8 <= len(recent) <= 800:
        result["sessions"] = Decimal(len(recent) // 8)
    if all(w.km for w in recent):
        km = sum(Decimal(str(w.km)) for w in recent) * Decimal("1.05") / 8
        target = km.quantize(Decimal("0.1"), rounding=ROUND_DOWN)
        if 0 < target < 1000000:
            result["week"] = target
    return result


def page(request: HttpRequest, account: dict[str, str]) -> HttpResponse:
    from .models import TrainingGoal

    owned = TrainingGoal.objects.filter(owner=request.user)
    if request.method == "POST" and "delete" in request.POST:
        # A foreign id behaves exactly like an unknown one.
        goal_id = request.POST["delete"]
        if not re.fullmatch(r"[1-9][0-9]{0,17}", goal_id):
            return HttpResponse("Ungültiges Ziel.", status=400)
        owned.filter(pk=goal_id).delete()
        return redirect("goals")

    now = datetime.now(data.BERLIN)
    today = now.date()
    target = owned.filter(**RUN_GOAL).first()
    editing = request.method == "POST" and "running_pace" in request.POST
    running_form = RunningForm(
        request.POST if editing else None,
        initial={"running_pace": pace(int(target.target) if target else DEFAULT_PACE)},
    )
    if running_form.is_valid():
        owned.update_or_create(
            owner=request.user,
            **RUN_GOAL,
            defaults={"target": running_form.cleaned_data["running_pace"]},
        )
        return redirect("goals")
    saved = list(owned.exclude(**RUN_GOAL).order_by("sport", "kind"))
    first = period_start(today, False) - 8 * WEEK
    if any(g.kind == "year" for g in saved):
        first = min(today.replace(month=1, day=1), first)
    workouts: dict[str, list[Workout]] = defaultdict(list)
    with httpx.Client(trust_env=False, timeout=30) as client:
        for row in data.query(client, account, data.WORKOUTS, first, today):
            w = Workout.from_row(row)
            workouts[w.name].append(w)
    names = sorted(
        {"Running", "Walking", "Hiking", "Cycling"}
        | {name for name in workouts if len(name) <= 255}
        | {g.sport for g in saved},
        key=sport_label,
    )
    form = GoalForm(
        names,
        request.POST if request.method == "POST" and not editing else None,
        initial={"sport": sport_key("Running")},
    )
    if form.is_valid():
        values = form.cleaned_data
        owned.update_or_create(
            owner=request.user,
            sport=values["sport"],
            kind=values["kind"],
            defaults={"target": values["target"]},
        )
        return redirect("goals")

    cards = [
        (
            g.pk,
            sport_label(g.sport),
            KINDS[g.kind],
            progress(g.kind, float(g.target), workouts[g.sport], now),
        )
        for g in saved
    ]
    existing = {(g.sport, g.kind) for g in saved}
    ideas = [
        (sport_key(name), sport_label(name), kind, KINDS[kind], value)
        for name in names
        for kind, value in suggestions(workouts[name], today).items()
        if (name, kind) not in existing
    ]
    return render(
        request,
        "goals.html",
        {
            "page": "goals",
            "form": form,
            "cards": cards,
            "ideas": ideas,
            "running_form": running_form,
            "running_goal": target,
        },
        status=400 if form.is_bound or running_form.is_bound else 200,
    )
