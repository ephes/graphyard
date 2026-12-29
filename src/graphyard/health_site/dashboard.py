"""Calendar-based summaries for the private dashboard."""

from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from math import isclose
from statistics import mean
from urllib.parse import urlencode

import httpx
from django.core.paginator import Paginator

from . import data, training as analysis
from .charts import (
    Mark,
    big_duration,
    chart,
    clock,
    decimal,
    german,
    pace,
    total,
    total_duration,
)
from .sports import sport_label

PRESETS = {"30": "30 T", "90": "90 T", "1y": "1 J", "5y": "5 J", "all": "Alles"}
DAY = timedelta(days=1)


@dataclass(frozen=True)
class Period:
    start: date
    end: date
    key: str

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def params(self) -> dict[str, str]:
        if self.key == "custom":
            return {"from": self.start.isoformat(), "to": self.end.isoformat()}
        return {"range": self.key}


def period(params, first: date, today: date, default: str = "90") -> Period:
    if "from" in params or "to" in params:
        start = date.fromisoformat(params.get("from", ""))
        end = date.fromisoformat(params.get("to", ""))
        if not date(1970, 1, 1) <= start <= end <= today:
            raise ValueError
        return Period(start, end, "custom")
    key = params.get("range", default)
    if key == "all":
        start = min(first, today)
    elif key in ("1y", "5y"):
        year = today.year - int(key[0])
        try:
            start = today.replace(year=year) + DAY
        except ValueError:  # Feb 29
            start = date(year, 3, 1)
    elif key in ("30", "90"):
        start = today - int(key) * DAY + DAY
    else:
        raise ValueError
    return Period(start, today, key)


BODY_TITLES = {
    "weight_body_mass": "Gewicht",
    "body_fat_percentage": "Körperfettanteil",
    "fat_mass": "Fettmasse",
    "lean_body_mass": "Fettfreie Masse",
    "body_mass_index": "BMI",
    "height": "Körpergröße",
    "waist_circumference": "Taillenumfang",
}


def body_row(row: dict[str, str]) -> dict[str, str]:
    return {k: row[k] for k in ("metric", "_time", "_value")}


# Some sources store one reading twice: as measured and rounded to one decimal.
SAME_READING = 0.05 + 1e-9  # 20.05 - 20 is a little more than 0.05.


def readings(rows: list[dict[str, str]]) -> dict[str, list[tuple[str, float]]]:
    """UTC timestamp and value per metric. Copies of one reading count once."""
    instants: dict[tuple[str, str], list[float]] = defaultdict(list)
    for row in rows:
        instants[row["metric"], row["_time"]].append(float(row["_value"]))
    result: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for (metric, stamp), values in instants.items():
        if len(values) > 1 and max(values) - min(values) <= SAME_READING:
            values = [mean(values)]
        result[metric].extend((stamp, value) for value in values)
    return result


def body_context(rows: list[dict[str, str]], window: Period) -> list[dict]:
    series: dict[str, list[tuple[datetime, float]]] = defaultdict(list)
    # Flux returns UTC timestamps. Pair before converting to local days or
    # averaging, including across the repeated hour at the end of DST.
    weights: dict[str, set[float]] = defaultdict(set)
    percentages: dict[str, set[float]] = defaultdict(set)
    for key, samples in readings(rows).items():
        for stamp, value in samples:
            series[key].append((data.local(stamp), value))
            if key == "weight_body_mass":
                weights[stamp].add(value)
            elif key == "body_fat_percentage":
                percentages[stamp].add(value)
    for stamp, values in percentages.items():
        kg = weights.get(stamp)
        if kg and len(kg) == len(values) == 1:
            (weight,) = kg
            (percent,) = values
            if weight > 0 and 0 <= percent <= 100:
                series["fat_mass"].append((data.local(stamp), weight * percent / 100))

    metrics = []
    for key, title in BODY_TITLES.items():
        unit = "kg/m²" if key == "body_mass_index" else data.BODY_UNITS.get(key, "kg")
        metric = measurement_context(series[key], window, unit)
        if metric:
            metric.update(
                key=key,
                title=title,
                unit=unit,
                delta_unit="Prozentpunkte" if unit == "%" else unit,
            )
            metrics.append(metric)
    return metrics


def measurement_context(
    samples: list[tuple[datetime, float]],
    window: Period,
    unit: str,
    show: Callable[..., str] = decimal,
) -> dict:
    by_day: dict[date, list[float]] = defaultdict(list)
    for when, value in samples:
        by_day[when.date()].append(value)
    selected = [(t, v) for t, v in samples if window.start <= t.date() <= window.end]
    if not selected:
        return {}
    daily = {
        day: values[0] if len(values) == 1 else mean(values)
        for day, values in by_day.items()
    }
    offsets = [i * DAY for i in range(7)]
    trend = {
        day: mean(daily[d] for offset in offsets if (d := day - offset) in daily)
        for day in sorted(daily)
        if window.start <= day <= window.end
    }
    start, end = min(trend), max(trend)
    change = trend[end] - trend[start]
    step = 30 if window.days > 2800 else 7 if window.days > 400 else 1
    # At one point per 30 days, a two-week pause is narrower than the line.
    pause = max(7, step) * DAY
    rate_days, rate_label = (
        (365.25, "Pro Jahr")
        if window.days > 800
        else (365.25 / 12, "Pro Monat")
        if window.days > 180
        else (7, "Pro Woche")
    )
    marks = []
    previous = None
    groups: list[list[date]] = []
    for day in trend:
        bucket = (day - window.start).days // step
        if (
            previous is None
            or day - previous > pause
            or bucket != (previous - window.start).days // step
        ):
            groups.append([])
        groups[-1].append(day)
        previous = day
    previous = None
    for group in groups:
        first, last = group[0], group[-1]
        gap = previous is None or first - previous > pause
        previous = last
        if step == 1:
            for i, value in enumerate(by_day[last]):
                marks.append(
                    Mark(
                        last,
                        value,
                        f"{last:%d.%m.%Y} · {show(value)} {unit} · Trend {show(trend[last])} {unit}",
                        trend[last] if i == 0 else None,
                        gap,
                    )
                )
        else:
            avg = mean(daily[d] for d in group)
            smoothed = mean(trend[d] for d in group)
            marks.append(
                Mark(
                    first + (last - first) // 2,
                    avg,
                    f"{first:%d.%m.%y} – {last:%d.%m.%y} · Ø {show(avg)} {unit} · Ø Trend {show(smoothed)} {unit}",
                    smoothed,
                    gap,
                )
            )
    values = [v for _, v in selected]
    return {
        "plot": chart(marks, window.start, window.end, unit, line_only=step > 1),
        "step": step,
        "pause": pause.days,
        "samples": [(t, show(v)) for t, v in reversed(selected)],
        "count": german(f"{len(selected):,}"),
        "latest": show(values[-1]),
        "last": end,
        "trend": show(trend[end]),
        "change": show(change, signed=True) if end > start else None,
        "rate_label": rate_label,
        "rate": show(change * rate_days / (end - start).days, signed=True)
        if end > start
        else None,
        "low": show(min(values)),
        "high": show(max(values)),
    }


def measurement_rows(body: list[dict]) -> list[tuple[str, list[str]]]:
    """One row per instant. Repeated values of a metric share their cell."""
    rows: dict[float, tuple[datetime, list[list[str]]]] = {}
    for column, metric in enumerate(body):
        for when, value in metric["samples"]:
            row = rows.setdefault(when.timestamp(), (when, [[] for _ in body]))
            row[1][column].append(value)
    minutes = Counter(int(stamp // 60) for stamp in rows)
    return [
        (
            # Seconds only matter if they tell two rows apart.
            f"{when:%d.%m.%Y · %H:%M:%S}"
            if minutes[int(stamp // 60)] > 1
            else f"{when:%d.%m.%Y · %H:%M}",
            [" / ".join(dict.fromkeys(values)) or "–" for values in cells],
        )
        for stamp, (when, cells) in sorted(rows.items(), reverse=True)
    ]


@dataclass(frozen=True)
class Workout:
    start: datetime
    name: str
    seconds: float
    km: float | None

    @classmethod
    def from_row(cls, row: dict[str, str]) -> "Workout":
        return cls(
            data.local(row["_time"]),
            row["name"],
            max(0, float(row.get("duration") or 0)),
            data.distance_km(row),
        )

    @property
    def speed(self) -> float | None:
        return self.km * 3600 / self.seconds if self.km and self.seconds > 0 else None


def sport_key(name: str) -> str:
    # Keep activity names out of URLs and access logs.
    return sha256(name.encode()).hexdigest()[:16]


def period_start(day: date, monthly: bool) -> date:
    return day.replace(day=1) if monthly else day - day.weekday() * DAY


def tempo_plot(
    items: list[Workout],
    window: Period,
    periods: list[date],
    per_km: bool,
    target: int | None = None,
) -> dict:
    monthly = window.days > 370
    grouped: dict[date, list[Workout]] = defaultdict(list)
    for w in items:
        grouped[period_start(w.start.date(), monthly)].append(w)
    fmt = pace if per_km else decimal
    unit = "min/km" if per_km else "km/h"
    speeds = []
    previous = -2
    for i, day in enumerate(periods):
        current = analysis.rate(grouped[day], per_km)
        if current is None:
            continue
        recent = [w for d in periods[max(0, i - 3) : i + 1] for w in grouped[d]]
        avg = analysis.rate(recent, per_km)
        assert avg is not None
        label = f"{day:%m/%Y}" if monthly else f"KW {day:%V/%G}"
        first = max(day, window.start)
        last = (
            min(periods[i + 1] - DAY, window.end)
            if i + 1 < len(periods)
            else window.end
        )
        speeds.append(
            Mark(
                first + (last - first) // 2,
                current,
                f"{label} · Ø {fmt(current)} {unit} · Trend {fmt(avg)} {unit}",
                avg,
                i != previous + 1,
            )
        )
        previous = i
    samples = []
    if target is not None:
        for w in items:
            assert w.km
            value = w.seconds / w.km
            samples.append(
                Mark(
                    w.start.date(),
                    value,
                    f"{w.start:%d.%m.%Y · %H:%M} · {decimal(w.km)} km · {pace(value)} min/km",
                )
            )
    return chart(
        speeds,
        window.start,
        window.end,
        unit,
        samples=samples,
        target=target,
        invert=per_km and bool(samples),
    )


def running_context(
    runs: list[Workout],
    history: list[Workout],
    goal: int | None,
) -> dict:
    target = goal or analysis.DEFAULT_PACE
    result: dict = {"target": pace(target), "suggested": goal is None}
    average = analysis.rate(runs, True)
    if average is None:
        return result
    previous = analysis.rate(history, True)
    months: dict[date, list[Workout]] = defaultdict(list)
    for w in runs:
        months[w.start.date().replace(day=1)].append(w)
    best, month = min(
        (analysis.rate(group, True) or 0, day) for day, group in months.items()
    )

    def under_target(value: float) -> bool:
        # A metre-to-kilometre conversion can move an exact tie by a few ulps.
        return value < target and not isclose(value, target, rel_tol=1e-12)

    faster = sum(1 for w in runs if w.km and under_target(w.seconds / w.km))
    return {
        **result,
        "average": pace(average),
        "reached": under_target(average),
        "count": len(runs),
        "faster": faster,
        "share": decimal(100 * faster / len(runs)),
        "month": month,
        "best": pace(best),
        "change": pace(average - previous, signed=True)
        if previous is not None
        else None,
        "previous": pace(previous) if previous is not None else None,
    }


def workout_context(
    rows: list[Workout],
    window: Period,
    sport: str,
    *,
    detail: bool = True,
    goal: int | None = None,
) -> dict:
    names = {
        sport_key(w.name): w.name
        for w in rows
        if window.start <= w.start.date() <= window.end
    }
    cleared = bool(sport and sport not in names)
    if cleared:
        sport = ""
    items = []
    counts: dict[str, int] = defaultdict(int)
    for workout in rows:
        if window.start <= workout.start.date() <= window.end:
            counts[workout.name] += 1
            if not sport or workout.name == names.get(sport):
                items.append(workout)
    sports = sorted(
        ((key, sport_label(name), counts[name]) for key, name in names.items()),
        key=lambda entry: (entry[1], entry[0]),
    )
    result: dict = {"sports": sports, "sport": sport, "cleared": cleared}
    single = bool(sport) or len(counts) == 1
    running = single and items[0].name in analysis.RUNNING
    runs = []
    if not sport or running:
        previous_start = window.start - window.days * DAY
        runs = [w for w in items if analysis.valid_run(w)]
        history = [
            w
            for w in rows
            if previous_start <= w.start.date() < window.start
            and (not sport or w.name == names[sport])
            and analysis.valid_run(w)
        ]
        result["running"] = running_context(runs, history, goal)
    if not items:
        return result

    monthly = window.days > 370
    grouped: dict[date, list[Workout]] = defaultdict(list)
    for w in items:
        grouped[period_start(w.start.date(), monthly)].append(w)
    day = period_start(window.start, monthly)
    periods = []
    while day <= window.end:
        periods.append(day)
        day = period_start(day + 32 * DAY, True) if monthly else day + 7 * DAY
    bars: dict[str, list[Mark]] = defaultdict(list)
    if runs:
        result["running"]["plot"] = tempo_plot(
            runs, window, periods, True, goal or analysis.DEFAULT_PACE
        )
    per_km = single and analysis.uses_pace(items[0].name)
    unit = "min/km" if per_km else "km/h"
    fmt = pace if per_km else decimal
    anniversary = (window.end.month, window.end.day) >= (
        window.start.month,
        window.start.day,
    )
    full_years = window.end.year - window.start.year - (not anniversary)
    interval = "year" if full_years >= 6 else "month" if monthly else "week"
    volumes: dict[date, list[Workout]] = {day: grouped[day] for day in periods}
    if interval == "year":
        volumes = {
            date(year, 1, 1): []
            for year in range(window.start.year, window.end.year + 1)
        }
        for w in items:
            volumes[date(w.start.year, 1, 1)].append(w)
    for day, group in volumes.items():
        label = {
            "year": f"{day:%Y}",
            "month": f"{day:%m/%Y}",
            "week": f"KW {day:%V/%G}",
        }[interval]
        duration = sum(w.seconds for w in group)
        distance = sum(w.km or 0 for w in group)
        bars["count"].append(Mark(day, len(group), f"{label} · Anzahl {len(group)}"))
        bars["hours"].append(
            Mark(day, duration / 3600, f"{label} · {total_duration(duration)}")
        )
        info = f"{decimal(distance)} km" if distance else "keine Strecke erfasst"
        bars["distance"].append(Mark(day, distance, f"{label} · {info}"))

    total_km = sum(w.km or 0 for w in items)
    result.update(
        {
            "count": len(items),
            "duration": big_duration(sum(w.seconds for w in items)),
            "km": total(total_km) if total_km else None,
            "covered": sum(w.km is not None for w in items),
            "monthly": monthly,
            "volume_period": {"year": "Jahr", "month": "Monat", "week": "Woche"}[
                interval
            ],
            "single": single,
            "unit": unit,
            "per_km": per_km,
            "name": sport_label(items[0].name) if single else "",
            "volume": [
                chart(
                    bars[key],
                    window.start,
                    window.end,
                    unit,
                    bars=True,
                    interval=interval,
                )
                for key, unit in (
                    ("count", "Anzahl"),
                    ("hours", "h"),
                    ("distance", "km"),
                )
                if key != "distance" or total_km
            ],
            "workouts": [
                (
                    w.start,
                    sport_label(w.name),
                    clock(w.seconds),
                    decimal(w.km) if w.km else "–",
                    analysis.tempo(w),
                )
                for w in items
            ],
        }
    )
    if single and detail:
        history = [
            w for w in rows if w.name == items[0].name and w.start.date() < window.start
        ]
        result.update(
            analysis.volume_comparison(items, history, window.start, window.end)
        )
        if monthly:
            # Hundreds of weekly bars are thinner than a pixel.
            del result["weekly"]
        else:
            result["volume"][1:] = result["weekly"]
    tempo_items = runs if running else [w for w in items if w.speed]
    if single and detail and tempo_items:
        plot = (
            result["running"]["plot"]
            if running
            else tempo_plot(tempo_items, window, periods, per_km)
        )
        cut = window.start + (window.days // 2) * DAY
        before = analysis.rate([w for w in tempo_items if w.start.date() < cut], per_km)
        after = analysis.rate([w for w in tempo_items if w.start.date() >= cut], per_km)
        result.update(
            {
                "speed_plot": plot,
                "speed": fmt(analysis.rate(tempo_items, per_km) or 0),
                "kmh": decimal(analysis.rate(tempo_items, False) or 0),
                "before": fmt(before) if before else None,
                "after": fmt(after) if after else None,
                "delta": fmt(after - before, signed=True) if before and after else None,
                "cut": cut,
            }
        )
        result.update(analysis.comparisons(tempo_items, window.start, window.end))
        best = max(
            (w for w in tempo_items if w.speed and w.seconds >= 600),
            key=lambda w: w.speed or 0,
            default=None,
        )
        if best and best.speed and best.km:
            result["best"] = analysis.effort(best)
    return result


def context(
    username: str, account: dict[str, str], params, page: str, goal: int | None = None
) -> dict:
    from . import daily  # Builds on the functions above.

    today = datetime.now(data.BERLIN).date()
    try:
        window = period(
            params, date(1970, 1, 1), today, "5y" if page == "workouts" else "90"
        )
    except ValueError:
        return {
            "invalid": True,
            "page": page,
            "today": today,
            "start": params.get("from", ""),
            "end": params.get("to", ""),
            "sport": params.get("sport", ""),
        }
    measurements: list[dict[str, str]] = []
    everyday: list[dict[str, str]] = []
    workouts: list[Workout] = []
    with httpx.Client(trust_env=False, timeout=30) as client:

        def values(pipeline: str) -> list[dict[str, str]]:
            return data.history(
                client,
                username,
                account,
                pipeline,
                window.start - 6 * DAY,
                window.end,
                body_row,
            )

        if page in ("overview", "weight"):
            measurements = values(data.BODY)
        if page in ("overview", "daily"):
            everyday = values(data.DAILY)
        if page in ("overview", "workouts"):
            start = window.start
            if page == "workouts" and window.key != "all":
                start = min(
                    period_start(start, False) - 4 * analysis.WEEK,
                    start - window.days * DAY,
                )
            workouts = data.history(
                client,
                username,
                account,
                data.WORKOUTS,
                start,
                window.end,
                Workout.from_row,
            )
    if window.key == "all":
        first = min(
            [today]
            + [data.local(r["_time"]).date() for r in measurements + everyday]
            + [w.start.date() for w in workouts]
        )
        window = Period(first, today, "all")
    sport = params.get("sport", "") if page == "workouts" else ""
    body = body_context(measurements, window)
    training = workout_context(
        workouts, window, sport, detail=page == "workouts", goal=goal
    )
    query = window.params()
    if training["sport"]:
        query["sport"] = training["sport"]
    rows = training.get("workouts", [])
    if page == "weight":
        rows = measurement_rows(body)
    elif page == "daily":
        rows = daily.table(everyday, window, today)
    return {
        "page": page,
        "window": window,
        "presets": PRESETS.items(),
        "today": today,
        "body": body,
        "weight": next((m for m in body if m["key"] == "weight_body_mass"), None),
        "composition": [m for m in body if m["key"] != "weight_body_mass"],
        "daily": daily.context(everyday, window, today),
        "training": training,
        "range_query": urlencode(window.params()),
        "explicit_range": "range" in params or window.key == "custom",
        "query": urlencode(query),
        "details": Paginator(rows, 30).get_page(params.get("page")),
    }
