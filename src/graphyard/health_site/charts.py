"""Coordinates are percentages. Labels and dots keep their size at any width."""

import math
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta


MONTHS = "Jan Feb Mär Apr Mai Jun Jul Aug Sep Okt Nov Dez".split()


def german(text: str) -> str:
    return text.translate(str.maketrans(",.-", ".,−"))


def decimal(value: float, *, signed: bool = False) -> str:
    if round(value, 1) == 0:
        return "0,0"
    return german(f"{value:+,.1f}" if signed else f"{value:,.1f}")


def whole(value: float, *, signed: bool = False) -> str:
    count = round(value)
    return german(f"{count:+,}" if signed and count else f"{count:,}")


def hours(value: float, *, signed: bool = False) -> str:
    """7.2 hours become 7:12."""
    hour, minute = divmod(abs(round(value * 60)), 60)
    prefix = ("+" if value > 0 else "−") if signed and hour + minute else ""
    return f"{prefix}{hour}:{minute:02}"


def total(value: float) -> str:
    return german(f"{value:,.0f}") if value >= 1000 else decimal(value)


def pace(seconds: float, *, signed: bool = False) -> str:
    minutes, s = divmod(abs(round(seconds)), 60)
    prefix = ("+" if seconds > 0 else "−") if signed and round(seconds) else ""
    return f"{prefix}{minutes}:{s:02}"


def total_duration(seconds: float) -> str:
    hours, minutes = divmod(int((seconds + 30) // 60), 60)
    return f"{hours} h {minutes} min"


def big_duration(seconds: float) -> str:
    if seconds >= 100 * 3600:
        return german(f"{seconds / 3600:,.0f}") + " h"
    return total_duration(seconds)


def clock(seconds: float) -> str:
    minutes, s = divmod(round(seconds), 60)
    h, m = divmod(minutes, 60)
    return f"{h}:{m:02}:{s:02}"


@dataclass(frozen=True)
class Mark:
    day: date
    value: float
    label: str
    trend: float | None = None
    gap: bool = False


def thin(items: list, limit: int = 6) -> list:
    return items[:: max(1, math.ceil(len(items) / limit))]


def calendar_labels(start: date, end: date) -> list[tuple[str, str]]:
    """Label round calendar dates instead of equal fractions of the range."""
    span = (end - start).days
    if not span:
        return [("50.00", f"{start:%d.%m.%y}")]
    if span <= 45:
        days = [start + timedelta(days=i) for i in range(span + 1)]
        if span > 7:
            days = [day for day in days if day.weekday() == 0]
        entries = [(day, f"{day:%d.%m.}") for day in days]
    else:
        entries = []
        for month in range(
            start.year * 12 + start.month - 1, end.year * 12 + end.month
        ):
            day = date(month // 12, month % 12 + 1, 1)
            if start <= day <= end:
                name = MONTHS[day.month - 1]
                entries.append((day, name if span <= 370 else f"{name} {day:%y}"))
        if span > 3 * 366:
            entries = [(day, str(day.year)) for day, _ in entries if day.month == 1]
        elif span > 370:
            entries = [entry for entry in entries if entry[0].month in (1, 7)]
    return [
        (f"{100 * (day - start).days / span:.2f}", label)
        for day, label in thin(entries)
    ]


def bar_labels(days: list[date], interval: str) -> list[tuple[str, str]]:
    entries = []
    for i, day in enumerate(days):
        if interval == "year":
            label = str(day.year)
        elif interval == "quarter":
            label = f"Q{(day.month - 1) // 3 + 1}/{day:%y}"
        elif interval == "month":
            label = f"{MONTHS[day.month - 1]} {day:%y}"
        else:
            label = f"KW {day:%V}"
        if len(days) > 14 and interval == "week":
            sunday = day + timedelta(days=6)
            if sunday.day > 7:
                continue
            label = MONTHS[sunday.month - 1]
        elif len(days) > 14 and interval in {"month", "quarter"}:
            if day.month != 1:
                continue
            label = str(day.year)
        entries.append((f"{100 * (i + 0.5) / len(days):.2f}", label))
    return thin(entries, 6 if len(days) > 14 else 4)


def chart(
    marks: list[Mark],
    start: date,
    end: date,
    unit: str,
    *,
    bars: bool = False,
    interval: str = "week",
    line_only: bool = False,
    samples: list[Mark] | None = None,
    target: float | None = None,
    invert: bool = False,
    spans: Iterable[tuple[str, date, date]] = (),
) -> dict:
    if not marks:
        return {}
    values = [m.value for m in marks] + [m.trend for m in marks if m.trend is not None]
    if samples:
        values.extend(m.value for m in samples)
    if target is not None:
        values.append(target)
    low = 0.0 if bars else min(values)
    high = max(values)
    floor = {"Anzahl": 1, "min/km": 5}.get(unit, 0.1)
    raw_step = max((high - low) / 5, floor)
    scale = 10 ** math.floor(math.log10(raw_step))
    step = next(n * scale for n in (1, 2, 5, 10) if n * scale >= raw_step)
    if unit == "min/km":
        step = next(
            (seconds for seconds in (5, 10, 15, 30) if seconds >= raw_step),
            60 * math.ceil(raw_step / 60),
        )
    if unit == "Anzahl":
        step = math.ceil(step)
    bottom = math.floor(low / step)
    top = math.ceil(high / step)
    if top - bottom < 2:
        if not bars:
            bottom -= 1
        top += 1

    def y(value: float) -> float:
        position = 100 * (top - value / step) / (top - bottom)
        return 100 - position if invert else position

    ticks = []
    for i in range(bottom, top + 1):
        value = i * step
        label = german(f"{value:,.0f}") if step % 1 == 0 else decimal(value)
        if unit == "min/km":
            label = pace(value)
        ticks.append((f"{y(value):.3f}", label))
    span = (end - start).days
    labels = (
        bar_labels([mark.day for mark in marks], interval)
        if bars
        else calendar_labels(start, end)
    )
    dots: list[dict] = []
    lines: list[list[str]] = []
    averages: list[list[str]] = []
    width = 100 / len(marks)
    bar_width = min(0.74 * width, 9)
    points = marks
    if samples:
        points = sorted(marks + samples, key=lambda mark: mark.day)
    for index, mark in enumerate(points):
        x = (
            (index + 0.5) * width
            if bars
            else 100 * (mark.day - start).days / span
            if span
            else 50
        )
        # With only the line drawn, its points must sit on it.
        shown = mark.trend if line_only and mark.trend is not None else mark.value
        height = y(shown)
        dots.append(
            {
                "x": f"{x:.3f}",
                "y": f"{height:.3f}",
                "label": mark.label,
                "average": bool(samples) and mark.trend is not None,
                "left": f"{x - bar_width / 2:.3f}",
                "height": f"{100 - height:.3f}",
                "line": None,
            }
        )
        if mark.trend is not None:
            if bars and len(marks) == 1:
                lines.append([f"13,{y(mark.trend):.3f}", f"87,{y(mark.trend):.3f}"])
                continue
            if mark.gap or not lines:
                lines.append([])
                averages.append([])
            if samples:
                averages[-1].append(f"{x:.3f},{height:.3f}")
            lines[-1].append(f"{x:.3f},{y(mark.trend):.3f}")
            dots[-1]["line"] = len(lines) - 1
    for dot in dots:
        # A lone point has no line, so it must stay visible.
        line = dot.pop("line")
        dot["quiet"] = line_only and line is not None and len(lines[line]) > 1
    bands = []
    for kind, first, last in spans:
        # Every day is a band around its point, so one day stays visible.
        left, right = (
            min(100.0, max(0.0, 100 * ((day - start).days + half) / span))
            if span
            else 50 + 100 * half
            for day, half in ((first, -0.5), (last, 0.5))
        )
        if left < right:
            bands.append((kind, f"{left:.3f}", f"{right - left:.3f}"))
    return {
        "ticks": ticks,
        "labels": labels,
        "unit": unit,
        "dots": dots,
        "paths": [" ".join(line) for line in lines if len(line) > 1],
        "averages": [" ".join(line) for line in averages if len(line) > 1],
        "target_y": f"{y(target):.3f}" if target is not None else None,
        "spans": bands,
        "bars": bars,
        "width": f"{bar_width:.3f}",
    }
