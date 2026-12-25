"""Fixed values for the experiment rules. Every number is invented."""

import random
from datetime import date, timedelta
from math import exp

import pytest

from graphyard.health_site import trend

DAY = timedelta(days=1)
START = date(2027, 3, 1)


def line(first, days, base, per_week, wobble=0.4):
    """A line with a fixed +w, -w alternation gives the same result everywhere."""
    return {
        first + i * DAY: base + per_week * i / 7 + wobble * (-1) ** i
        for i in range(days)
    }


def test_slope_in_kg_per_month():
    result = trend.slope(line(START, 56, 80, 0.7, wobble=0), START, START + 55 * DAY)
    assert round(result.value, 6) == round(0.1 * trend.MONTH, 6)
    assert result.error < 1e-9
    assert (result.weighed, result.days) == (56, 56)


def test_uncertainty_is_doubled():
    # 56 days with 0.4 kg: 2 * sqrt(8.95 / 54 / 14630) * 30.4375 = 0.205
    result = trend.slope(line(START, 56, 80, 0), START, START + 55 * DAY)
    assert (round(result.value, 3), round(result.error, 3)) == (-0.023, 0.205)
    assert (round(result.low, 2), round(result.high, 2)) == (-0.36, 0.31)


def test_needs_three_weeks_and_every_second_day():
    data = line(START, 56, 80, 0)
    assert trend.slope(data, START, START + 19 * DAY) is None
    assert trend.slope(data, START, START + 20 * DAY)
    end = START + 55 * DAY
    half = {day: kg for i, (day, kg) in enumerate(data.items()) if i % 2 == 0}
    assert trend.slope(half, START, end)
    third = {day: kg for i, (day, kg) in enumerate(data.items()) if i % 3 == 0}
    assert trend.slope(third, START, end) is None
    assert trend.slope({}, START, end) is None
    assert trend.slope(data, START, START - DAY) is None


def test_jump_during_a_break_does_not_tilt_the_line():
    data = line(START, 28, 80, 0, wobble=0) | line(
        START + 28 * DAY, 28, 81, 0, wobble=0
    )
    trip = [(START + 28 * DAY, START + 30 * DAY)]
    assert trend.slope(data, START, START + 55 * DAY).value > 0.5
    result = trend.slope(data, START, START + 55 * DAY, trip)
    assert abs(result.value) < 1e-9 and result.days == 56 - 3 - trend.RUN_IN


def test_words_for_the_direction():
    def word(value, error):
        return trend.direction(trend.Slope(value, error, 50, 56))

    assert trend.direction(None) == "Richtung noch unklar"
    assert word(1.0, 0.3) == "steigt" and word(-1.0, 0.3) == "sinkt"
    assert word(0.1, 0.3) == "hält"
    assert word(0.6, 0.4) == "hält oder steigt"
    assert word(-0.6, 0.4) == "hält oder sinkt"
    assert word(0.0, 0.8) == "Richtung noch unklar"


def test_comparison_starts_after_the_previous_experiment():
    assert trend.before(START, []) == (START - 56 * DAY, START - DAY)
    other = START - 28 * DAY
    assert trend.before(START, [other, START - 90 * DAY]) == (
        other + 7 * DAY,
        START - DAY,
    )


def test_verdict():
    rising = trend.Slope(1.2, 0.25, 50, 56)
    flat = trend.Slope(0.0, 0.25, 45, 49)
    unsure = trend.Slope(0.8, 0.5, 20, 21)
    assert trend.verdict(rising, flat, 0.9, True).word == "wirkt"
    assert trend.verdict(flat, flat, 0.9, True).word == "wirkt nicht"
    assert trend.verdict(rising, unsure, 0.9, True).word == "nicht erkennbar"
    assert trend.verdict(rising, flat, 0.69, True).reason == "zu selten umgesetzt"
    assert (
        trend.verdict(rising, None, 0.9, True).reason
        == "zu wenige Messungen im Versuch"
    )
    assert trend.verdict(None, flat, 0.9, True).reason == "zu wenige Messungen davor"
    assert trend.verdict(rising, flat, 0.9, False).word == "kein Urteil"
    assert trend.verdict(rising, flat, 0.9, False).reason == "unruhiger Start"
    assert trend.verdict(rising, flat, 0.69, False).reason == "zu selten umgesetzt"


def test_limits_of_a_steady_start():
    for month, week, steady in (
        (0.4, 0.7, True),
        (-0.4, -0.7, True),
        (0.5, 0, False),
        (-0.5, 0, False),
        (0, 0.8, False),
        (0, -0.8, False),
    ):
        assert trend.Shift(month, week).steady is steady


def test_a_gain_during_a_break_counts_before_the_start():
    span = START - 56 * DAY, START - DAY
    data = line(span[0], 42, 80, 0, wobble=0) | line(
        START - 14 * DAY, 14, 82, 0, wobble=0
    )
    holidays = [(START - 14 * DAY, START - DAY)]
    assert abs(trend.slope(data, *span, holidays).value) < 1e-9
    shift = trend.shift(data, span, holidays)
    assert shift.month > trend.STEADY and shift.week > trend.STEADY_WEEK
    assert trend.shift({}, span) == trend.Shift()


def simulate(level, runs=600):
    """Share of "wirkt" in percent: without the rule, only by the slope, with both.

    level gives the invented weight without noise, days count from the start.
    The noise carries over from day to day (water) and one day in eight is missing.
    """
    rng = random.Random(5)
    wrong = [0, 0, 0]
    span = START - 56 * DAY, START - DAY
    for _ in range(runs):
        water, data = 0.0, {}
        for i in range(-66, 56):
            water = 0.6 * water + rng.gauss(0, 0.34)
            if rng.random() < 0.88:
                data[START + i * DAY] = 80 + level(i) + water + rng.gauss(0, 0.4)
        prior = trend.slope(data, *span)
        during = trend.slope(data, START + 7 * DAY, START + 55 * DAY)
        shift = trend.shift(data, span)
        rules = True, trend.Shift(shift.month).steady, shift.steady
        for i, steady in enumerate(rules):
            wrong[i] += trend.verdict(prior, during, 1, steady).word == "wirkt"
    return [100 * count / runs for count in wrong]


def rise(rate, end=0):
    """Rises by rate kg per month until the day end, then stays."""
    return lambda i: rate / trend.MONTH * min(0, i - end)


def bump(kilos, days):
    """Rises only in the last days before the start and slowly goes back."""
    return lambda i: (
        kilos * max(0, i + days) / days if i < 0 else kilos * exp(-i / 20)
    )


@pytest.mark.parametrize(
    "level,shares",
    [
        (rise(0.5), (22, 3, 3)),
        (rise(1), (73, 0, 0)),
        (rise(3), (100, 0, 0)),
        (bump(2, 14), (91, 16, 1)),
        (bump(3, 7), (96, 42, 5)),
        (bump(2, 7), (73, 46, 21)),
        # A real effect of 0.9 kg per month after a calm start stays visible.
        (lambda i: -0.9 / trend.MONTH * max(0, i), (62, 60, 59)),
    ],
)
def test_useless_experiments_in_the_documentation(level, shares):
    """The table in docs/health-site.md. Change both together."""
    assert simulate(level) == pytest.approx(shares, abs=1)


@pytest.mark.parametrize("rate", [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 1, 1.5, 3])
def test_useless_experiment_after_a_rise_is_no_success(rate):
    # 5 percent is what the range allows anyway.
    assert simulate(rise(rate))[2] <= 5
    assert simulate(rise(rate, end=-21))[2] <= 5


def test_steep_rise_that_flattens_is_no_success():
    without, _, both = simulate(lambda i: 3 * (1 - exp(-(i + 56) / 30)))
    assert without > 60 and both <= 5


def test_small_effects_as_the_page_says():
    # "Eine Wirkung von 0,3 kg im Monat ... in weniger als 10 von 100 Fällen"
    share = simulate(lambda i: -0.3 / trend.MONTH * max(0, i), runs=2000)[2]
    assert share < 10


def test_seven_day_average_needs_three_days():
    data = {START: 80.0, START + DAY: 81.0}
    assert trend.average(data, START + DAY) is None
    data[START + 2 * DAY] = 82.0
    assert trend.average(data, START + 6 * DAY) == 81.0
    assert trend.average(data, START + 7 * DAY) is None
