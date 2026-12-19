"""Coordinates are percentages. Labels and dots keep their size at any width."""

import math
from dataclasses import dataclass
from datetime import date, timedelta


def decimal(value: float, *, signed: bool = False) -> str:
    if round(value, 1) == 0:
        return "0,0"
    return (f"{value:+.1f}" if signed else f"{value:.1f}").replace(".", ",")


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
    marks: list[Mark], start: date, end: date, unit: str, *, bars: bool = False
) -> dict:
    if not marks:
        return {}
    values = [m.value for m in marks] + [m.trend for m in marks if m.trend is not None]
    low = 0.0 if bars else min(values)
    high = max(values)
    raw_step = max((high - low) / 4, 1 if unit == "Anzahl" else 0.1)
    scale = 10 ** math.floor(math.log10(raw_step))
    step = next(n * scale for n in (1, 2, 5, 10) if n * scale >= raw_step)
    if unit == "Anzahl":
        step = math.ceil(step)
    bottom = math.floor(low / step)
    top = math.ceil(high / step)
    if top - bottom < 2:
        if not bars:
            bottom -= 1
        top += 1

    def y(value: float) -> float:
        return 100 * (top - value / step) / (top - bottom)

    ticks = []
    for i in range(bottom, top + 1):
        value = i * step
        label = str(round(value)) if step % 1 == 0 else decimal(value)
        ticks.append((f"{y(value):.3f}", label))
    span = (end - start).days
    labels = []
    if bars:
        last = len(marks) - 1
        for i in sorted({0, last // 2, last}):
            day = marks[i].day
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
    width = 100 / len(marks)
    for index, mark in enumerate(marks):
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
                "left": f"{x - 0.37 * width:.3f}",
                "height": f"{100 - height:.3f}",
            }
        )
        if mark.trend is not None:
            if mark.gap or not lines:
                lines.append([])
            lines[-1].append(f"{x:.3f},{y(mark.trend):.3f}")
    return {
        "ticks": ticks,
        "labels": labels,
        "unit": unit,
        "dots": dots,
        "paths": [" ".join(line) for line in lines if len(line) > 1],
        "bars": bars,
        "width": f"{0.74 * width:.3f}",
    }
