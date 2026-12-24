"""Steps and sleep: one value per calendar day, days without data stay empty."""

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from statistics import mean

from . import data
from .charts import Mark, chart, hours, whole
from .dashboard import DAY, Period, measurement_context, period_start

NO_DATA = "keine Daten"


@dataclass(frozen=True)
class Series:
    key: str
    title: str
    unit: str
    show: Callable[..., str]
    scale: float = 1


SERIES = (
    Series("step_count", "Schritte", "Schritte", whole),
    Series("sleep_duration", "Schlaf", "h", hours, 1 / 60),
)


def by_day(rows: list[dict[str, str]], key: str) -> dict[date, float]:
    return {
        data.local(row["_time"]).date(): float(row["_value"])
        for row in rows
        if row["metric"] == key
    }


def averages(series: Series, days: dict[date, float], window: Period) -> dict:
    """Mean per calendar week, month or year of the days with data."""
    interval = (
        "year" if window.days > 6 * 366 else "month" if window.days > 370 else "week"
    )

    def begin(day: date) -> date:
        if interval == "year":
            return day.replace(month=1, day=1)
        return period_start(day, interval == "month")

    groups: dict[date, list[float]] = defaultdict(list)
    for i in range(window.days):
        day = window.start + i * DAY
        group = groups[begin(day)]
        if day in days:
            group.append(days[day])
    marks = []
    for day, values in groups.items():
        label = {"year": f"{day:%Y}", "month": f"{day:%m/%Y}"}.get(
            interval, f"KW {day:%V/%G}"
        )
        if values:
            count = f"{len(values)} {'Tag' if len(values) == 1 else 'Tage'}"
            text = f"Ø {series.show(mean(values))} {series.unit} · {count}"
        else:
            text = NO_DATA
        marks.append(Mark(day, mean(values or [0]), f"{label} · {text}"))
    return {
        "period": {"year": "Jahr", "month": "Monat", "week": "Woche"}[interval],
        "averages": chart(
            marks, window.start, window.end, series.unit, bars=True, interval=interval
        ),
    }


def context(rows: list[dict[str, str]], window: Period, today: date) -> list[dict]:
    result = []
    for series in SERIES:
        days = {
            day: value * series.scale for day, value in by_day(rows, series.key).items()
        }
        # Steps still grow today. A partial day would pull down every average.
        running = days.pop(today, None) if series.key == "step_count" else None
        noon = time(12, tzinfo=data.BERLIN)
        metric = measurement_context(
            [(datetime.combine(day, noon), days[day]) for day in sorted(days)],
            window,
            series.unit,
            series.show,
        )
        if metric:
            metric.update(averages(series, days, window))
        metric.update(
            key=series.key,
            title=series.title,
            unit=series.unit,
            today=series.show(running)
            if running is not None and window.end == today
            else None,
        )
        result.append(metric)
    return result


def table(
    rows: list[dict[str, str]], window: Period, today: date
) -> list[tuple[date, list[str]]]:
    """Every day since the first value, so gaps are visible."""
    columns = [(series, by_day(rows, series.key)) for series in SERIES]
    # The rows also hold the lead of the averages, before the window.
    start = min(
        (day for _, days in columns for day in days if day >= window.start),
        default=today + DAY,
    )

    def cell(series: Series, days: dict[date, float], day: date) -> str:
        if day not in days:
            return NO_DATA
        text = f"{series.show(days[day] * series.scale)}"
        partial = day == today and series.key == "step_count"
        return f"bisher {text}" if partial else text

    return [
        (day, [cell(series, days, day) for series, days in columns])
        for i in range((window.end - start).days + 1)
        for day in [window.end - timedelta(days=i)]
    ]
