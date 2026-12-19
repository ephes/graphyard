"""Coordinates are percentages. Labels and dots keep their size at any width."""

import math
from dataclasses import dataclass
from datetime import date, timedelta


def decimal(value: float, *, signed: bool = False) -> str:
    if round(value, 1) == 0:
        return "0,0"
    return (f"{value:+.1f}" if signed else f"{value:.1f}").replace(".", ",")


def pace(seconds: float, *, signed: bool = False) -> str:
    minutes, s = divmod(abs(round(seconds)), 60)
    prefix = ("+" if seconds > 0 else "−") if signed and round(seconds) else ""
    return f"{prefix}{minutes}:{s:02}"


def total_duration(seconds: float) -> str:
    hours, minutes = divmod(int((seconds + 30) // 60), 60)
    return f"{hours} h {minutes} min"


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


def chart(
    marks: list[Mark],
    start: date,
    end: date,
    unit: str,
    *,
    bars: bool = False,
    interval: str = "",
    samples: list[Mark] | None = None,
    target: float | None = None,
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
    raw_step = max((high - low) / 4, 1 if unit in {"Anzahl", "min/km"} else 0.1)
    scale = 10 ** math.floor(math.log10(raw_step))
    step = next(n * scale for n in (1, 2, 5, 10) if n * scale >= raw_step)
    if unit == "min/km":
        step = next(
            (seconds for seconds in (1, 2, 5, 10, 15, 30) if seconds >= raw_step),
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
        return 100 - position if target is not None else position

    ticks = []
    for i in range(bottom, top + 1):
        value = i * step
        label = str(round(value)) if step % 1 == 0 else decimal(value)
        if unit == "min/km":
            label = pace(value)
        ticks.append((f"{y(value):.3f}", label))
    span = (end - start).days
    labels = []
    if bars:
        last = len(marks) - 1
        for i in sorted({0, last // 2, last}):
            day = marks[i].day
            if interval == "quarter":
                label = f"Q{(day.month - 1) // 3 + 1}/{day:%y}"
            elif interval == "week":
                label = day.strftime("KW %V/%g" if span >= 370 else "KW %V")
            else:
                label = day.strftime("%m/%y" if span >= 370 else "KW %V")
            labels.append((f"{100 * (i + 0.5) / len(marks):.2f}", label))
    else:
        for i in range(min(4, span) + 1):
            ratio = i / min(4, span) if span else 0.5
            day = start + timedelta(days=round(span * ratio))
            labels.append(
                (
                    f"{ratio * 100:.2f}",
                    day.strftime("%d.%m.%y" if span > 330 else "%d.%m."),
                )
            )

    dots = []
    lines: list[list[str]] = []
    averages: list[list[str]] = []
    width = 100 / len(marks)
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
        height = y(mark.value)
        dots.append(
            {
                "x": f"{x:.3f}",
                "y": f"{height:.3f}",
                "label": mark.label,
                "average": target is not None and mark.trend is not None,
                "left": f"{x - 0.37 * width:.3f}",
                "height": f"{100 - height:.3f}",
            }
        )
        if mark.trend is not None:
            if bars and len(marks) == 1:
                lines.append([f"13,{y(mark.trend):.3f}", f"87,{y(mark.trend):.3f}"])
                continue
            if mark.gap or not lines:
                lines.append([])
                averages.append([])
            if target is not None:
                averages[-1].append(f"{x:.3f},{height:.3f}")
            lines[-1].append(f"{x:.3f},{y(mark.trend):.3f}")
    return {
        "ticks": ticks,
        "labels": labels,
        "unit": unit,
        "dots": dots,
        "paths": [" ".join(line) for line in lines if len(line) > 1],
        "averages": [" ".join(line) for line in averages if len(line) > 1],
        "target_y": f"{y(target):.3f}" if target is not None else None,
        "bars": bars,
        "width": f"{0.74 * width:.3f}",
    }
