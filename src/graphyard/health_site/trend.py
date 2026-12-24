"""Honest weight trends for the experiments page. Standard library only.

Input are daily means in kg by calendar day. Periods include both ends and
slopes are in kg per month.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from math import sqrt
from statistics import mean

DAY = timedelta(days=1)
MONTH = 365.25 / 12
RUN_IN = 7  # Days after a start or a break that do not count (mostly water).
WINDOW = 56  # Comparison before a start and current direction: eight weeks.
MIN_DAYS = 21  # Shortest usable span, without breaks and run-in.
MIN_SHARE = 0.5  # Weighed at least every second day.
SPREAD = 2.0  # Widens the error because consecutive days depend on each other.
Z = 1.645  # 90 percent range.
RELEVANT = 0.9  # kg per month. Smaller differences do not matter in daily life.
MIN_DONE = 0.7  # Below this share the experiment did not really happen.

Span = tuple[date, date]


@dataclass(frozen=True)
class Slope:
    value: float
    error: float
    weighed: int
    days: int

    @property
    def low(self) -> float:
        return self.value - Z * self.error

    @property
    def high(self) -> float:
        return self.value + Z * self.error


def slope(
    daily: dict[date, float], start: date, end: date, breaks: Iterable[Span] = ()
) -> Slope | None:
    """Fit one common slope. Every break starts a new piece with its own level."""
    breaks = [(first, last + RUN_IN * DAY) for first, last in breaks]
    pieces: list[list[tuple[int, float]]] = [[]]
    days = 0
    for offset in range((end - start).days + 1):
        day = start + offset * DAY
        if any(first <= day <= last for first, last in breaks):
            if pieces[-1]:
                pieces.append([])
            continue
        days += 1
        if day in daily:
            pieces[-1].append((offset, daily[day]))
    pieces = [piece for piece in pieces if len(piece) > 1]
    weighed = sum(map(len, pieces))
    if days < MIN_DAYS or weighed < MIN_SHARE * days:
        return None
    centred: list[tuple[float, float]] = []
    for piece in pieces:
        x0, y0 = mean(x for x, _ in piece), mean(y for _, y in piece)
        centred.extend((x - x0, y - y0) for x, y in piece)
    sxx = sum(x * x for x, _ in centred)
    per_day = sum(x * y for x, y in centred) / sxx
    rest = sum((y - per_day * x) ** 2 for x, y in centred)
    error = SPREAD * sqrt(rest / (weighed - len(pieces) - 1) / sxx)
    return Slope(MONTH * per_day, MONTH * error, weighed, days)


def direction(now: Slope | None) -> str:
    """Name a direction only if the whole range agrees."""
    if now is None:
        return "Richtung noch unklar"
    if now.low > 0:
        return "steigt"
    if now.high < 0:
        return "sinkt"
    may_rise, may_fall = now.high >= RELEVANT, now.low <= -RELEVANT
    if may_rise and may_fall:
        return "Richtung noch unklar"
    if may_rise:
        return "hält oder steigt"
    return "hält oder sinkt" if may_fall else "hält"


def before(start: date, earlier_starts: Sequence[date]) -> Span:
    """Compare with eight weeks, but do not reach across the previous start."""
    first = start - WINDOW * DAY
    for other in earlier_starts:
        if other < start:
            first = max(first, other + RUN_IN * DAY)
    return first, start - DAY


@dataclass(frozen=True)
class Verdict:
    word: str
    reason: str = ""  # Only without numbers.
    change: float = 0
    low: float = 0
    high: float = 0


def verdict(prior: Slope | None, during: Slope | None, done: float) -> Verdict:
    """Difference of the slopes. Negative means rising less than before."""
    if done < MIN_DONE:
        return Verdict("nicht erkennbar", "zu selten umgesetzt")
    if during is None:
        return Verdict("nicht erkennbar", "zu wenige Messungen im Versuch")
    if prior is None:
        return Verdict("nicht erkennbar", "zu wenige Messungen davor")
    change = during.value - prior.value
    error = sqrt(prior.error**2 + during.error**2)
    low, high = change - Z * error, change + Z * error
    if high < 0:
        word = "wirkt"
    elif low > -RELEVANT:
        word = "wirkt nicht"
    else:
        word = "nicht erkennbar"
    return Verdict(word, "", change, low, high)


def average(daily: dict[date, float], day: date) -> float | None:
    """Seven calendar days, only with at least three weighed days."""
    values = [daily[d] for i in range(7) if (d := day - i * DAY) in daily]
    return mean(values) if len(values) >= 3 else None
