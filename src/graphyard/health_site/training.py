"""Comparisons of complete workouts. All calendar keys use Berlin dates."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from typing import TYPE_CHECKING

from .charts import Mark, chart, clock, decimal, pace, total_duration

if TYPE_CHECKING:
    from .dashboard import Workout

WEEK = timedelta(weeks=1)
RUNNING = {"Running", "Laufen"}
DEFAULT_PACE = 360


def valid_run(w: Workout) -> bool:
    return (
        w.name in RUNNING
        and w.km is not None
        and w.km >= 1
        and 150 <= w.seconds / w.km <= 900
    )


def uses_pace(name: str) -> bool:
    return name in RUNNING or name in {"Walking", "Hiking", "Gehen", "Wandern"}


def limits(name: str) -> tuple[int, int, int]:
    return (
        (10, 25, 50)
        if name in {"Cycling", "Radfahren", "Hand Cycling"}
        else (5, 10, 15)
    )


def bands(name: str) -> list[str]:
    a, b, c = limits(name)
    return [
        f"unter {a} km",
        f"{a} bis unter {b} km",
        f"{b} bis unter {c} km",
        f"ab {c} km",
    ]


def band(name: str, km: float) -> int:
    return sum(km >= threshold for threshold in limits(name))


def rate(items: list[Workout], per_km: bool) -> float | None:
    valid = [w for w in items if w.speed]
    if not valid:
        return None
    distance = sum(w.km or 0 for w in valid)
    seconds = sum(w.seconds for w in valid)
    return seconds / distance if per_km else distance * 3600 / seconds


def tempo(w: Workout) -> str:
    if not w.km or not w.speed:
        return "–"
    if uses_pace(w.name):
        return pace(w.seconds / w.km) + " min/km"
    return decimal(w.speed) + " km/h"


def effort(w: Workout) -> tuple[str, str, str, str]:
    assert w.km
    return tempo(w), f"{decimal(w.km)} km", clock(w.seconds), f"{w.start:%d.%m.%Y}"


def comparisons(items: list[Workout], start: date, end: date) -> dict:
    name = items[0].name
    per_km = uses_pace(name)
    valid = [w for w in items if w.speed]
    efforts = []
    for threshold in limits(name):
        best = max(
            (w for w in valid if w.km and w.km >= threshold),
            key=lambda w: w.speed or 0,
            default=None,
        )
        if best:
            efforts.append((threshold, effort(best)))

    # Quarters say little about a few weeks.
    monthly = (end - start).days < 200
    size = 1 if monthly else 3

    def bucket(day: date) -> int:
        return (day.year * 12 + day.month - 1) // size

    groups: dict[int, dict[int, list[Workout]]] = defaultdict(lambda: defaultdict(list))
    for w in valid:
        assert w.km
        groups[band(name, w.km)][bucket(w.start.date())].append(w)

    plots = []
    for index, label in enumerate(bands(name)):
        if index not in groups:
            continue
        durations, rates = [], []
        previous = None
        for q in range(bucket(start), bucket(end) + 1):
            year, month = divmod(q * size, 12)
            day = date(year, month + 1, 1)
            rows = groups[index][q]
            seconds = sum(w.seconds for w in rows) / len(rows) if rows else 0
            value = rate(rows, per_km)
            text = f"{day:%m/%Y}" if monthly else f"Q{month // 3 + 1} {year}"
            text += f" · {len(rows)} {'Einheit' if len(rows) == 1 else 'Einheiten'}"
            if value:
                average = (
                    pace(value) + " min/km" if per_km else decimal(value) + " km/h"
                )
                text += f" · Ø {clock(seconds)} · {average}"
                middle = day + timedelta(days=15 if monthly else 45)
                rates.append(
                    Mark(
                        min(max(middle, start), end),
                        value,
                        text,
                        value,
                        previous != q - 1,
                    )
                )
                previous = q
            durations.append(Mark(day, seconds / 60, text))
        plots.append(
            (
                label,
                chart(
                    durations,
                    start,
                    end,
                    "min",
                    bars=True,
                    interval="month" if monthly else "quarter",
                ),
                chart(
                    rates,
                    start,
                    end,
                    "min/km" if per_km else "km/h",
                    invert=per_km,
                ),
            )
        )
    return {
        "efforts": efforts,
        "bands": plots,
        "band_period": "Monat" if monthly else "Quartal",
    }


def volume_comparison(
    items: list[Workout], history: list[Workout], start: date, end: date
) -> dict:
    weeks: dict[date, list[Workout]] = defaultdict(list)
    months: dict[date, list[Workout]] = defaultdict(list)
    for w in history + items:
        day = w.start.date()
        weeks[day - timedelta(days=day.weekday())].append(w)
        if start <= day <= end:
            months[day.replace(day=1)].append(w)
    hours, distances = [], []
    day = start - timedelta(days=start.weekday())
    while day <= end:
        current = [w for w in weeks[day] if start <= w.start.date() <= end]
        previous = [w for i in range(1, 5) for w in weeks[day - i * WEEK]]
        label = f"KW {day:%V/%G}"
        duration = sum(w.seconds for w in current)
        avg = sum(w.seconds for w in previous) / 4
        hours.append(
            Mark(
                day,
                duration / 3600,
                f"{label} · {total_duration(duration)} · Ø davor {total_duration(avg)}",
                avg / 3600,
            )
        )
        km = sum(w.km or 0 for w in current)
        avg = sum(w.km or 0 for w in previous) / 4
        value = f"{decimal(km)} km" if km or not current else "keine Strecke erfasst"
        distances.append(
            Mark(day, km, f"{label} · {value} · Ø davor {decimal(avg)} km", avg)
        )
        day += WEEK
    longest = []
    for month in sorted(months, reverse=True):
        far = max(months[month], key=lambda w: w.km or 0)
        long = max(months[month], key=lambda w: w.seconds)
        longest.append(
            (
                month,
                f"{decimal(far.km)} km · {far.start:%d.%m.}" if far.km else "–",
                f"{clock(long.seconds)} · {long.start:%d.%m.}",
            )
        )
    return {
        "weekly": [
            chart(marks, start, end, unit, bars=True, interval="week")
            for marks, unit in [(hours, "h"), (distances, "km")]
            if unit == "h" or any(w.km for w in items)
        ],
        "longest": longest,
    }
