"""Calendar-based summaries for the private dashboard."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from statistics import mean
from urllib.parse import urlencode

from django.core.paginator import Paginator

from . import data
from .charts import Mark, chart, clock, decimal, total_duration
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


def period(params, first: date, today: date) -> Period:
    if "from" in params or "to" in params:
        start = date.fromisoformat(params.get("from", ""))
        end = date.fromisoformat(params.get("to", ""))
        if not date(1970, 1, 1) <= start <= end <= today:
            raise ValueError
        return Period(start, end, "custom")
    key = params.get("range", "90")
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


def body_context(rows: list[dict[str, str]], window: Period) -> list[dict]:
    series: dict[str, list[tuple[datetime, float]]] = defaultdict(list)
    # Flux returns UTC timestamps. Pair before converting to local days or
    # averaging, including across the repeated hour at the end of DST.
    weights: dict[str, set[float]] = defaultdict(set)
    percentages: dict[str, set[float]] = defaultdict(set)
    for row in rows:
        key, stamp, value = row["metric"], row["_time"], float(row["_value"])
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
    samples: list[tuple[datetime, float]], window: Period, unit: str
) -> dict:
    by_day: dict[date, list[float]] = defaultdict(list)
    for when, value in samples:
        by_day[when.date()].append(value)
    selected = [(t, v) for t, v in samples if window.start <= t.date() <= window.end]
    if not selected:
        return {}
    daily = {day: mean(values) for day, values in by_day.items()}
    trend = {
        day: mean(daily[d] for i in range(7) if (d := day - i * DAY) in daily)
        for day in sorted(daily)
        if window.start <= day <= window.end
    }
    start, end = min(trend), max(trend)
    change = trend[end] - trend[start]
    step = 30 if window.days > 2800 else 7 if window.days > 400 else 1
    marks = []
    previous = None
    groups: list[list[date]] = []
    for day in trend:
        bucket = (day - window.start).days // step
        if (
            previous is None
            or day - previous > 7 * DAY
            or bucket != (previous - window.start).days // step
        ):
            groups.append([])
        groups[-1].append(day)
        previous = day
    previous = None
    for group in groups:
        first, last = group[0], group[-1]
        gap = previous is None or first - previous > 7 * DAY
        previous = last
        if step == 1:
            for i, value in enumerate(by_day[last]):
                marks.append(
                    Mark(
                        last,
                        value,
                        f"{last:%d.%m.%Y} · {decimal(value)} {unit} · Trend {decimal(trend[last])} {unit}",
                        trend[last] if i == 0 else None,
                        gap,
                    )
                )
        else:
            avg = mean(daily[d] for d in group)
            smoothed = mean(trend[d] for d in group)
            marks.append(
                Mark(
                    last,
                    avg,
                    f"{first:%d.%m.%y} – {last:%d.%m.%y} · Ø {decimal(avg)} {unit} · Ø Trend {decimal(smoothed)} {unit}",
                    smoothed,
                    gap,
                )
            )
    values = [v for _, v in selected]
    return {
        "plot": chart(marks, window.start, window.end, unit),
        "step": step,
        "samples": [(t, decimal(v)) for t, v in reversed(selected)],
        "latest": decimal(values[-1]),
        "last": end,
        "trend": decimal(trend[end]),
        "change": decimal(change, signed=True) if end > start else None,
        "weekly": decimal(change * 7 / (end - start).days, signed=True)
        if end > start
        else None,
        "low": decimal(min(values)),
        "high": decimal(max(values)),
    }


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


def speed(items: list[Workout]) -> float | None:
    valid = [w for w in items if w.speed]
    if not valid:
        return None
    return sum(w.km or 0 for w in valid) * 3600 / sum(w.seconds for w in valid)


def sport_key(name: str) -> str:
    # Keep activity names out of URLs and access logs.
    return sha256(name.encode()).hexdigest()[:16]


def period_start(day: date, monthly: bool) -> date:
    return day.replace(day=1) if monthly else day - day.weekday() * DAY


def workout_context(rows: list[Workout], window: Period, sport: str) -> dict:
    names = {sport_key(w.name): w.name for w in rows}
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
    speeds = []
    single = len({w.name for w in items}) == 1
    for i, day in enumerate(periods):
        group = grouped[day]
        label = f"{day:%m/%Y}" if monthly else f"KW {day:%V/%G}"
        duration = sum(w.seconds for w in group)
        distance = sum(w.km or 0 for w in group)
        bars["count"].append(Mark(day, len(group), f"{label} · Anzahl {len(group)}"))
        bars["hours"].append(
            Mark(day, duration / 3600, f"{label} · {total_duration(duration)}")
        )
        info = f"{decimal(distance)} km" if distance else "keine Strecke erfasst"
        bars["distance"].append(Mark(day, distance, f"{label} · {info}"))
        current = speed(group)
        if single and current:
            recent = [w for d in periods[max(0, i - 3) : i + 1] for w in grouped[d]]
            avg = speed(recent)
            assert avg is not None
            speeds.append(
                Mark(
                    max(day, window.start),
                    current,
                    f"{label} · {decimal(current)} km/h · Trend {decimal(avg)} km/h",
                    avg,
                    i == 0 or speed(grouped[periods[i - 1]]) is None,
                )
            )

    total_km = sum(w.km or 0 for w in items)
    result.update(
        {
            "count": len(items),
            "duration": total_duration(sum(w.seconds for w in items)),
            "km": decimal(total_km) if total_km else None,
            "covered": sum(w.km is not None for w in items),
            "monthly": monthly,
            "single": single,
            "name": sport_label(items[0].name) if single else "",
            "volume": [
                chart(bars[key], window.start, window.end, unit, bars=True)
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
                    decimal(w.speed) if w.speed else "–",
                )
                for w in items
            ],
        }
    )
    if speeds:
        cut = window.start + (window.days // 2) * DAY
        before = speed([w for w in items if w.start.date() < cut])
        after = speed([w for w in items if w.start.date() >= cut])
        result.update(
            {
                "speed_plot": chart(speeds, window.start, window.end, "km/h"),
                "speed": decimal(speed(items) or 0),
                "before": decimal(before) if before else None,
                "after": decimal(after) if after else None,
                "delta": decimal(after - before, signed=True)
                if before and after
                else None,
                "cut": cut,
            }
        )
        best = max(
            (w for w in items if w.speed and w.seconds >= 600),
            key=lambda w: w.speed or 0,
            default=None,
        )
        if best and best.speed and best.km:
            result["best"] = (
                f"{decimal(best.speed)} km/h · {decimal(best.km)} km · {best.start:%d.%m.%Y}"
            )
    return result


def context(account: dict[str, str], params, page: str) -> dict:
    today = datetime.now(data.BERLIN).date()
    try:
        window = period(params, date(1970, 1, 1), today)
    except ValueError:
        return {"invalid": True, "page": page}
    measurements, workouts = [], []
    if page != "workouts":
        measurements = list(
            data.query(account, data.BODY, window.start - 6 * DAY, window.end)
        )
    if page != "weight":
        workouts = [
            Workout.from_row(row)
            for row in data.query(account, data.WORKOUTS, window.start, window.end)
        ]
    if window.key == "all":
        first = min(
            [today]
            + [data.local(r["_time"]).date() for r in measurements]
            + [w.start.date() for w in workouts]
        )
        window = Period(first, today, "all")
    sport = params.get("sport", "") if page == "workouts" else ""
    body = body_context(measurements, window)
    training = workout_context(workouts, window, sport)
    query = window.params()
    if training["sport"]:
        query["sport"] = training["sport"]
    rows = training.get("workouts", [])
    if page == "weight":
        rows = sorted(
            [
                (when, metric["title"], value, metric["unit"])
                for metric in body
                for when, value in metric["samples"]
            ],
            key=lambda row: row[0].timestamp(),
            reverse=True,
        )
    return {
        "page": page,
        "window": window,
        "presets": PRESETS.items(),
        "today": today,
        "body": body,
        "training": training,
        "range_query": urlencode(window.params()),
        "query": urlencode(query),
        "details": Paginator(rows, 30).get_page(params.get("page")),
    }
