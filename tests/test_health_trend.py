"""Fixed values for the experiment rules. Every number is invented."""

from datetime import date, timedelta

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
    assert trend.verdict(rising, flat, 0.9).word == "wirkt"
    assert trend.verdict(flat, flat, 0.9).word == "wirkt nicht"
    assert trend.verdict(rising, unsure, 0.9).word == "nicht erkennbar"
    assert trend.verdict(rising, flat, 0.69).reason == "zu selten umgesetzt"
    assert trend.verdict(rising, None, 0.9).reason == "zu wenige Messungen im Versuch"
    assert trend.verdict(None, flat, 0.9).reason == "zu wenige Messungen davor"


def test_seven_day_average_needs_three_days():
    data = {START: 80.0, START + DAY: 81.0}
    assert trend.average(data, START + DAY) is None
    data[START + 2 * DAY] = 82.0
    assert trend.average(data, START + 6 * DAY) == 81.0
    assert trend.average(data, START + 7 * DAY) is None
