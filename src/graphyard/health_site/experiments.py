"""One experiment at a time: daily ticks, breaks, a weight limit and an honest result."""

import re
from collections import defaultdict
from collections.abc import Callable, Iterable
from datetime import date, datetime
from statistics import mean
from typing import Any, NamedTuple

import httpx
from django import forms
from django.contrib.auth.base_user import AbstractBaseUser
from django.db import IntegrityError, transaction
from django.http import HttpRequest, HttpResponse, HttpResponseNotAllowed, QueryDict
from django.shortcuts import redirect, render
from django.urls import reverse

from . import data, trend
from .charts import Mark, chart, decimal, whole
from .daily import by_day
from .dashboard import Workout, body_row, readings
from .ideas import IDEAS, S3, explained
from .sports import is_strength
from .trend import DAY, Span

WEEKDAYS = "Mo Di Mi Do Fr Sa So".split()
DURATIONS = {
    28: "4 Wochen: Passt es in den Alltag?",
    56: "8 Wochen: grobes Urteil am Gewicht",
    84: "12 Wochen: besseres Urteil",
}
LONGEST = 364
MARKS = {
    "done": ("✓", "geschafft"),
    "missed": ("–", "nicht geschafft"),
    "open": ("", "noch offen"),
    "none": ("?", "keine Daten"),
    "off": ("II", "Pause"),
    "outside": ("", "gehört nicht zum Versuch"),
}


def current_day() -> date:
    return datetime.now(data.BERLIN).date()


class Rejected(Exception):
    """Nothing was saved. Carries a bound form with errors or a message."""

    def __init__(self, message: str = "", **bound: forms.Form):
        super().__init__()
        self.context = {"notice": message, **bound}


class DayField(forms.DateField):
    def __init__(self, **kwargs):
        widget = forms.DateInput(attrs={"type": "date"}, format="%Y-%m-%d")
        super().__init__(widget=widget, input_formats=["%Y-%m-%d"], **kwargs)


class KiloField(forms.DecimalField):
    widget = forms.TextInput(attrs={"inputmode": "decimal", "autocomplete": "off"})

    def to_python(self, value):
        return super().to_python(
            value.replace(",", ".") if isinstance(value, str) else value
        )

    def prepare_value(self, value):
        return value if value is None or isinstance(value, str) else decimal(value)


class StepsField(forms.IntegerField):
    widget = forms.TextInput(attrs={"inputmode": "numeric", "autocomplete": "off"})

    def to_python(self, value):
        # 8.000 means eight thousand here.
        return super().to_python(
            re.sub(r"[.\s]", "", value) if isinstance(value, str) else value
        )


class ExperimentForm(forms.Form):
    title = forms.CharField(label="Name", max_length=80)
    what = forms.CharField(
        label="Was genau tust du?",
        max_length=300,
        required=False,
        widget=forms.Textarea(attrs={"rows": 3}),
    )
    weekly = forms.TypedChoiceField(
        label="Abhaken",
        required=False,
        coerce=int,
        empty_value=None,
        choices=[("", "Ich tippe jeden Tag selbst")]
        + [
            (n, f"Automatisch: {n} {'Training' if n == 1 else 'Trainings'} pro Woche")
            for n in range(1, 8)
        ],
    )
    strength = forms.TypedChoiceField(
        label="Welche Trainings zählen?",
        required=False,
        coerce=lambda value: value == "True",
        empty_value=None,
        choices=[("", "Jede Sportart"), ("True", "Nur Krafttraining")],
    )
    steps = StepsField(
        label="Schrittziel pro Tag (leer: keins), zählt automatisch",
        min_value=500,
        max_value=100_000,
        required=False,
    )
    days = forms.TypedChoiceField(label="Dauer", coerce=int, initial=56)
    start = DayField(label="Läuft seit")

    def __init__(self, experiment, today: date, *args, **kwargs):
        kwargs.setdefault("auto_id", "versuch_%s")
        super().__init__(*args, **kwargs)
        durations = dict(DURATIONS)
        if experiment:
            weeks = experiment.days // 7
            durations.setdefault(experiment.days, f"{weeks} Wochen, verlängert")
        self.fields["days"].choices = sorted(durations.items())
        self.today = today
        self.experiment = experiment
        # Ticks belong to days, so the start stays once there are any.
        if not experiment or not experiment.start or experiment.checkin_set.exists():
            del self.fields["start"]
        else:
            self.fields["start"].widget.attrs["max"] = today.isoformat()

    def clean_strength(self) -> bool | None:
        # Without a weekly target there is nothing to choose from.
        return (
            self.cleaned_data["strength"] if self.cleaned_data.get("weekly") else None
        )

    def clean_steps(self) -> int | None:
        steps = self.cleaned_data["steps"]
        if steps and self.cleaned_data.get("weekly"):
            raise forms.ValidationError(
                "Bitte entweder Trainings oder Schritte zählen lassen."
            )
        return steps

    def clean_start(self) -> date:
        start = self.cleaned_data["start"]
        if not self.today - LONGEST * DAY <= start <= self.today:
            raise forms.ValidationError("Bitte einen Tag im letzten Jahr wählen.")
        # The day of a change may belong to both, as with "Starten".
        others = type(self.experiment).objects.filter(owner=self.experiment.owner)
        if others.filter(end__gt=start).exists():
            raise forms.ValidationError("Da lief noch ein anderer Versuch.")
        return start


class BreakForm(forms.Form):
    start = DayField(label="Von")
    end = DayField(label="Bis (leer: läuft noch)", required=False)

    def __init__(self, today: date, *args, **kwargs):
        super().__init__(*args, auto_id="pause_%s", **kwargs)
        self.today = today

    def clean(self) -> dict:
        values = super().clean() or self.cleaned_data
        start, end = values.get("start"), values.get("end")
        if start and "end" in values:
            if end and end < start:
                raise forms.ValidationError("Das Ende liegt vor dem Beginn.")
            if not end and start > self.today:
                raise forms.ValidationError(
                    "Für eine geplante Pause bitte auch das Ende eintragen."
                )
            if abs(start - self.today).days > 3660 or (
                end and end > self.today + LONGEST * DAY
            ):
                raise forms.ValidationError("Bitte das Datum prüfen.")
        return values


class LimitForm(forms.Form):
    base = KiloField(
        label="Haltegewicht (kg)",
        min_value=20,
        max_value=400,
        max_digits=4,
        decimal_places=1,
    )
    margin = KiloField(
        label="Spielraum (kg)",
        min_value=0.5,
        max_value=10,
        max_digits=3,
        decimal_places=1,
        initial=2.0,
    )
    action_text = forms.CharField(
        label="Was tust du, wenn du darüber liegst?", max_length=200, required=False
    )


# Actions. A valid one never reads InfluxDB, so ticking works without it.


def due(experiment) -> date:
    """The planned last day. The result is ready on the day after."""
    return experiment.start + (experiment.days - 1) * DAY


def own(owner, post: QueryDict):
    """A foreign id behaves exactly like an unknown one."""
    from .models import Experiment

    key = post.get("id", "")
    found = (
        Experiment.objects.filter(owner=owner, pk=key).first()
        if re.fullmatch(r"[1-9][0-9]{0,17}", key)
        else None
    )
    if found is None:
        raise Rejected("Diesen Versuch gibt es nicht mehr.")
    return found


def spans(owner, today: date) -> list[Span]:
    from .models import Break

    return [
        (b.start, max(b.start, today) if b.end is None else b.end)
        for b in Break.objects.filter(owner=owner)
    ]


def covered(day: date, breaks: Iterable[Span]) -> bool:
    return any(first <= day <= last for first, last in breaks)


def tickable(experiment, day: date, today: date, breaks: Iterable[Span]) -> bool:
    return (
        max(today - 6 * DAY, experiment.start) <= day <= min(today, due(experiment))
        and not experiment.weekly
        and not covered(day, breaks)
    )


def check(owner, post: QueryDict, today: date) -> str:
    # A page from before the last change must not tick the next experiment.
    experiment = own(owner, post)
    try:
        day = date.fromisoformat(post.get("day", ""))
        done = {"1": True, "0": False, "": None}[post.get("done", "")]
    except (KeyError, ValueError):
        raise Rejected("Diesen Tag kannst du nicht abhaken.") from None
    if (
        experiment.start is None
        or experiment.end
        or not tickable(experiment, day, today, spans(owner, today))
    ):
        raise Rejected("Diesen Tag kannst du nicht mehr abhaken.")
    if done is None:
        experiment.checkin_set.filter(day=day).delete()
    else:
        experiment.checkin_set.update_or_create(day=day, defaults={"done": done})
    return "heute"


def save(owner, post: QueryDict, today: date) -> str:
    from .models import Experiment

    experiment = own(owner, post) if post.get("id") else None
    if experiment and experiment.end:
        raise Rejected("Dieser Versuch ist schon beendet.")
    form = ExperimentForm(experiment, today, post)
    if not form.is_valid():
        raise Rejected(form=form, editing=experiment)
    if experiment is None:
        owned = Experiment.objects.filter(owner=owner)
        newest = owned.order_by("-pk").first()
        if (
            newest
            and newest.start is None
            and all(getattr(newest, k) == v for k, v in form.cleaned_data.items())
        ):
            return "naechste"  # The second of two quick taps.
        last = owned.order_by("-position").first()
        experiment = Experiment(owner=owner, position=last.position + 1 if last else 1)
    for name, value in form.cleaned_data.items():
        setattr(experiment, name, value)
    experiment.save()
    return "heute" if experiment.start else "naechste"


def start(owner, post: QueryDict, today: date) -> str:
    experiment = own(owner, post)
    if experiment.start is None:
        experiment.start = today
        try:
            with transaction.atomic():
                experiment.save()
        except IntegrityError:
            raise Rejected("Es läuft schon ein Versuch. Beende ihn zuerst.") from None
    return "heute"


def finish(owner, post: QueryDict, today: date) -> str:
    experiment = own(owner, post)
    if experiment.start is None or post.get("kept") not in ("0", "1"):
        raise Rejected("Dieser Versuch läuft noch nicht.")
    experiment.kept = post["kept"] == "1"
    anchor = "bleibt" if experiment.end else "heute"
    if experiment.end is None:
        experiment.end = min(today, due(experiment))
    experiment.save()
    return anchor


def extend(owner, post: QueryDict, today: date) -> str:
    # The form sends the new length, so a second tap changes nothing.
    experiment = own(owner, post)
    days = post.get("days", "")
    if experiment.end or not experiment.start or experiment.days + 28 > LONGEST:
        raise Rejected("Dieser Versuch lässt sich nicht verlängern.")
    if days == str(experiment.days + 28):
        experiment.days += 28
        experiment.save()
    return "heute"


def up(owner, post: QueryDict, today: date) -> str:
    from .models import Experiment

    experiment = own(owner, post)
    queue = list(
        Experiment.objects.filter(owner=owner, start__isnull=True).order_by(
            "position", "pk"
        )
    )
    if experiment in queue[1:]:
        index = queue.index(experiment)
        queue[index - 1 : index + 1] = queue[index], queue[index - 1]
        slots = sorted(item.position for item in queue)
        for item, position in zip(queue, slots, strict=True):
            item.position = position
        Experiment.objects.bulk_update(queue, ["position"])
    return "naechste"


def delete(owner, post: QueryDict, today: date) -> str:
    experiment = own(owner, post)
    experiment.delete()
    return "bleibt" if experiment.end else "naechste"


def pause(owner, post: QueryDict, today: date) -> str:
    from .models import Break

    form = BreakForm(today, post)
    if not form.is_valid():
        raise Rejected(break_form=form)
    values = form.cleaned_data
    breaks = Break.objects.filter(owner=owner)
    if breaks.filter(**values).exists():
        return "heute"
    if values["end"] is None and breaks.filter(end=None).exists():
        form.add_error(None, "Es läuft schon eine Pause.")
        raise Rejected(break_form=form)
    breaks.create(owner=owner, **values)
    return "heute"


def remove_break(owner, post: QueryDict, today: date) -> str:
    from .models import Break

    key = post.get("id", "")
    if re.fullmatch(r"[1-9][0-9]{0,17}", key):
        Break.objects.filter(owner=owner, pk=key).delete()
    return "gewicht"


def resume(owner, post: QueryDict, today: date) -> str:
    from .models import Break

    # The list names one break. The running experiment continues after all of them.
    current = Break.objects.filter(owner=owner, start__lte=today).exclude(end__lt=today)
    if re.fullmatch(r"[1-9][0-9]{0,17}", post.get("id", "")):
        current = current.filter(pk=post["id"])
    for item in current:
        if item.start == today:
            item.delete()
        else:
            item.end = today - DAY
            item.save()
    return "heute"


def limit(owner, post: QueryDict, today: date) -> str:
    from .models import WeightLimit

    form = LimitForm(post, auto_id="grenze_%s")
    if not form.is_valid():
        raise Rejected(limit_form=form)
    values = form.cleaned_data
    values["action"] = values.pop("action_text")
    WeightLimit.objects.update_or_create(owner=owner, defaults=values)
    return "gewicht"


ACTIONS: dict[str, Callable[[AbstractBaseUser, QueryDict, date], str]] = {
    action.__name__: action
    for action in (
        check,
        save,
        start,
        finish,
        extend,
        up,
        delete,
        pause,
        remove_break,
        resume,
        limit,
    )
}


# Reading and calculating.


class Loaded(NamedTuple):
    daily: dict[date, float]  # Mean weights
    sessions: list[date]
    steps: dict[date, float]
    strength: list[date]  # The sessions that are strength training


def load(
    username: str,
    account: dict[str, str],
    first: date,
    last: date,
    *,
    workouts: bool,
    steps: bool,
) -> Loaded | None:
    """None if InfluxDB does not answer."""
    try:
        with httpx.Client(trust_env=False, timeout=5) as client:
            # The parsers match the dashboard because both share cached blocks.
            rows = data.history(
                client, username, account, data.BODY, first - 6 * DAY, last, body_row
            )
            weighed: dict[date, list[float]] = defaultdict(list)
            for stamp, kg in readings(rows)["weight_body_mass"]:
                weighed[data.local(stamp).date()].append(kg)
            daily = {day: mean(values) for day, values in weighed.items()}
            sessions = (
                data.history(
                    client,
                    username,
                    account,
                    data.WORKOUTS,
                    first,
                    last,
                    Workout.from_row,
                )
                if workouts
                else []
            )
            walked = (
                data.history(
                    client, username, account, data.DAILY, first, last, body_row
                )
                if steps
                else []
            )
            return Loaded(
                daily,
                [w.start.date() for w in sessions],
                by_day(walked, "step_count"),
                [w.start.date() for w in sessions if is_strength(w.name)],
            )
    except (httpx.HTTPError, ValueError, KeyError):
        return None


def counting(experiment, loaded: Loaded | None) -> list[date]:
    """The sessions that count towards the weekly target."""
    if loaded is None:
        return []
    return loaded.strength if experiment.strength else loaded.sessions


def blocks(experiment, breaks: list[Span], today: date) -> list[Span]:
    """Finished seven-day blocks from the start on, without any break."""
    last = min(experiment.end or due(experiment), today - DAY)
    count = ((last - experiment.start).days + 1) // 7
    result = []
    for i in range(count):
        first = experiment.start + 7 * i * DAY
        if not any(covered(first + n * DAY, breaks) for n in range(7)):
            result.append((first, first + 6 * DAY))
    return result


def counted_state(
    experiment, day: date, today: date, steps: dict[date, float] | None
) -> str:
    """What a day without a tick says. Only a step goal knows more than "open"."""
    if not experiment.steps or steps is None:
        return "open"
    if day not in steps:
        # Today's first steps may not have arrived yet.
        return "none" if day < today else "open"
    if steps[day] >= experiment.steps:
        return "done"
    return "missed" if day < today else "open"


class Tally(NamedTuple):
    done: int
    counted: int
    missing: int = 0  # Days without any step data


def tally(
    experiment,
    breaks: list[Span],
    today: date,
    sessions: list[date],
    steps: dict[date, float] | None = None,
) -> Tally:
    """How many days (or weeks with a weekly target) worked out, and of how many."""
    if experiment.weekly:
        weeks = blocks(experiment, breaks, today)
        reached = sum(
            sum(first <= day <= last for day in sessions) >= experiment.weekly
            for first, last in weeks
        )
        return Tally(reached, len(weeks))
    ticks = {c.day: c.done for c in experiment.checkin_set.all()}
    last = min(experiment.end or due(experiment), today)
    states = []
    for i in range((last - experiment.start).days + 1):
        day = experiment.start + i * DAY
        if covered(day, breaks):
            continue
        state = counted_state(experiment, day, today, steps)
        if day in ticks:
            state = "done" if ticks[day] else "missed"
        # Today counts only once it is decided. Other open days count as not done.
        if day < today or state != "open":
            states.append(state)
    missing = states.count("none")
    return Tally(states.count("done"), len(states) - missing, missing)


def frequency(sessions: list[date], span: Span, breaks: list[Span]) -> str:
    days = {
        day
        for i in range((span[1] - span[0]).days + 1)
        if not covered(day := span[0] + i * DAY, breaks)
    }
    if not days:
        return "–"
    return decimal(7 * sum(day in days for day in sessions) / len(days))


TEXTS = {
    "wirkt": (
        "Im Versuch ist dein Gewicht langsamer gestiegen oder stärker gesunken als davor.",
        "Wenn es dir leichtfällt, behalte es und starte den nächsten Versuch.",
    ),
    "wirkt nicht": (
        "Ein Vorteil von mehr als 0,9 kg pro Monat ist unwahrscheinlich.",
        "Weglassen ist völlig in Ordnung. Dafür war der Versuch da.",
    ),
    "nicht erkennbar": (
        "Der Unterschied ist kleiner als das, was sich in dieser Zeit messen lässt.",
        "Nicht erkennbar heißt nicht wirkungslos. Fällt es dir leicht, behalte es. Willst du es genauer wissen, verlängere.",
    ),
    "unruhiger Start": (
        "Das ist keine ruhige Vergleichszeit. Oft lässt so etwas von allein nach, und dann führt der Vergleich in die Irre: Nach einem Anstieg sieht selbst ein nutzloser Versuch wie ein Erfolg aus, nach einer Abnahme ein guter wie ein Fehlschlag.",
        "Entscheide danach, ob es in deinen Alltag passt. Verlängern ändert an der Vergleichszeit nichts.",
    ),
    "zu selten umgesetzt": (
        "Zu selten umgesetzt: Unter 70 Prozent sagt das Gewicht nichts über den Versuch.",
        "Vielleicht war die Regel zu schwer. Eine kleinere Regel ist ein guter nächster Versuch.",
    ),
    "nichts gezählt": (
        "Noch kein Tag und keine volle Woche zählt. Der Versuch endete zu früh, oder es war immer Pause.",
        "Entscheide danach, ob es dir leichtfällt.",
    ),
    "zu wenige Schrittdaten": (
        "Zu wenige Schrittdaten: An mehr als 30 Prozent der Tage fehlen sie.",
        "Prüfe in HealthPush, ob die Schritte ankommen. Einzelne Tage aus der letzten Woche kannst du von Hand abhaken.",
    ),
    "zu wenige Messungen im Versuch": (
        "Zu wenige Messungen im Versuch. Nötig sind drei Wochen, in denen du mindestens jeden zweiten Tag gewogen hast. Die erste Woche zählt nicht.",
        "Entscheide danach, ob es dir leichtfällt.",
    ),
    "zu wenige Messungen davor": (
        "Zu wenige Messungen davor. Für den Vergleich fehlen drei Wochen, in denen du mindestens jeden zweiten Tag gewogen hast.",
        "Entscheide danach, ob es dir leichtfällt.",
    ),
}


def moved(shift: trend.Shift) -> str:
    if abs(shift.month) >= trend.STEADY:
        way = "gestiegen" if shift.month > 0 else "gesunken"
        return f"Vor dem Start ist dein Gewicht um {decimal(abs(shift.month))} kg pro Monat {way}."
    way = "über" if shift.week > 0 else "unter"
    return f"In der Woche vor dem Start lag dein Gewicht {decimal(abs(shift.week))} kg {way} dem Mittel der Wochen davor."


def result(
    experiment,
    others: list,
    daily: dict[date, float],
    sessions: list[date],
    breaks: list[Span],
    done: Tally,
) -> dict:
    last = experiment.end or due(experiment)
    earlier = [o for o in others if o.start and o.start < experiment.start]
    span = trend.before(experiment.start, [o.start for o in earlier])
    prior = trend.slope(daily, *span, breaks)
    shift = trend.shift(daily, span, breaks)
    during = trend.slope(daily, experiment.start + trend.RUN_IN * DAY, last, breaks)
    verdict = trend.verdict(
        prior, during, done.done / done.counted if done.counted else 0, shift.steady
    )
    if done.counted < trend.MIN_DONE * (done.counted + done.missing):
        verdict = trend.Verdict("nicht erkennbar", "zu wenige Schrittdaten")
    elif not done.counted:
        verdict = trend.Verdict("nicht erkennbar", "nichts gezählt")
    text, hint = TEXTS[verdict.reason or verdict.word]
    unsteady = verdict.reason == "unruhiger Start"
    if unsteady:
        text = f"{moved(shift)} {text}"
    context: dict[str, Any] = {
        "word": verdict.word,
        "text": text,
        "hint": hint,
        "unsteady": unsteady,
        "short": (last - experiment.start).days + 1 < 49,
        "sessions": [
            frequency(sessions, span, breaks),
            frequency(sessions, (experiment.start, last), breaks),
        ],
    }
    if span[0] <= span[1]:
        context["compared"] = span
        context["other"] = next(
            (o.title for o in earlier if (o.end or due(o)) >= span[0]),
            None,
        )
    if not verdict.reason:
        assert prior and during

        def place(value: float) -> float:  # The scale covers ±3 kg per month.
            return max(0.0, min(100.0, 50 + 50 * value / 3))

        left, right = place(verdict.low), place(verdict.high)
        context.update(
            prior=decimal(prior.value, signed=True),
            during=decimal(during.value, signed=True),
            # Subtract the rounded values so the sum on the screen adds up.
            change=decimal(round(during.value, 1) - round(prior.value, 1), signed=True),
            low=decimal(verdict.low, signed=True),
            high=decimal(verdict.high, signed=True),
            range={
                "x": f"{left:.1f}",
                "width": f"{right - left:.1f}",
                "middle": f"{place(verdict.change):.1f}",
            },
        )
    return context


def weight_plot(
    daily: dict[date, float],
    window: Span,
    experiment,
    breaks: list[Span],
    target: float | None = None,
) -> dict:
    marks = []
    previous = None
    days = [day for day in sorted(daily) if window[0] <= day <= window[1]]
    if not days:
        return {}
    for day in days:
        average = trend.average(daily, day)
        label = f"{day:%d.%m.%Y} · {decimal(daily[day])} kg"
        if average is not None:
            label += f" · 7-Tage-Mittel {decimal(average)} kg"
        gap = previous is None or (day - previous).days > 7
        marks.append(Mark(day, daily[day], label, average, gap))
        if average is not None:
            previous = day
    bands = [("off", first, last) for first, last in breaks]
    if experiment:
        last = min(experiment.end or due(experiment), window[1])
        bands.insert(0, ("span", experiment.start, last))
    return chart(
        marks,
        days[0],
        window[1],
        "kg",
        target=target,
        spans=[band for band in bands if band[1] <= window[1] and band[2] >= days[0]],
    )


def kinds(plot: dict) -> set[str]:
    return {kind for kind, *_ in plot.get("spans", ())}


def weight_context(
    daily: dict[date, float], today: date, experiment, breaks: list[Span], saved
) -> dict:
    ceiling = float(saved.base + saved.margin) if saved else None
    plot = weight_plot(
        daily, (today - 83 * DAY, today), experiment, breaks, target=ceiling
    )
    if not plot:
        return {}
    average = trend.average(daily, today)
    now = trend.slope(daily, today - (trend.WINDOW - 1) * DAY, today, breaks)
    context: dict[str, Any] = {
        "plot": plot,
        "word": trend.direction(now),
        "average": decimal(average) if average is not None else None,
        "kinds": kinds(plot),
    }
    if now:
        context.update(
            rate=decimal(now.value, signed=True),
            low=decimal(now.low, signed=True),
            high=decimal(now.high, signed=True),
        )
    if ceiling is not None:
        context["limit"] = decimal(ceiling)
        if average is not None:
            # Compare what the page shows. Being right at the limit is fine.
            distance = round(round(average, 1) - ceiling, 1)
            context["over" if distance > 0 else "below"] = decimal(abs(distance))
    return context


def week(
    experiment, breaks: list[Span], today: date, steps: dict[date, float] | None
) -> list[dict]:
    ticks = {c.day: c.done for c in experiment.checkin_set.all()}
    days = []
    for i in range(6, -1, -1):
        day = today - i * DAY
        tick = ticks.get(day)
        state = counted = counted_state(experiment, day, today, steps)
        # The value the next tap sends. Empty goes back to what was counted.
        following = "0" if counted == "done" else "1"
        if not experiment.start <= day <= due(experiment):
            state = "outside"
        elif covered(day, breaks):
            state = "off"
        elif tick is not None:
            state = "done" if tick else "missed"
            following = "0" if tick and counted != "missed" else ""
        mark, word = MARKS[state]
        if experiment.steps and state in ("done", "missed", "open"):
            if tick is not None:
                word += ", von Hand"
            elif steps and day in steps:
                word += f", {whole(steps[day])} Schritte"
        days.append(
            {
                "day": day,
                "name": WEEKDAYS[day.weekday()],
                "state": state,
                "mark": mark,
                "word": word,
                "next": following,
                "hand": bool(experiment.steps) and tick is not None,
                "tickable": tickable(experiment, day, today, breaks),
            }
        )
    return days


def active_context(
    experiment, breaks: list[Span], today: date, loaded: Loaded | None
) -> dict:
    sessions = counting(experiment, loaded)
    steps = loaded.steps if loaded else None
    finished = today > due(experiment)
    context: dict[str, Any] = {
        "item": experiment,
        "idea": explained(experiment),
        "finished": finished,
        "day": (today - experiment.start).days + 1,
        "due": due(experiment),
        "ready": due(experiment) + DAY,
        "longer": experiment.days + 28 if experiment.days + 28 <= LONGEST else None,
        "off": next((first for first, last in breaks if first <= today <= last), None),
    }
    if not experiment.weekly:
        context["week"] = week(experiment, breaks, today, steps)
        context["today"] = context["week"][-1]
        context["late"] = finished and any(d["tickable"] for d in context["week"])
    if loaded or not (experiment.weekly or experiment.steps):
        context["tally"] = tally(experiment, breaks, today, sessions, steps)
    if experiment.steps:
        context["goal"] = whole(experiment.steps)
        if steps and today in steps:
            context["walked"] = {
                "count": whole(steps[today]),
                "percent": min(100, int(100 * steps[today] / experiment.steps)),
            }
    if experiment.weekly and not finished and loaded:
        first = today - (context["day"] - 1) % 7 * DAY
        count = sum(first <= day <= today for day in sessions)
        context["block"] = {
            "count": count,
            "end": first + 6 * DAY,
            "off": any(covered(first + n * DAY, breaks) for n in range(7)),
            "percent": min(100, 100 * count // experiment.weekly),
        }
    return context


def details(request: HttpRequest, account: dict[str, str], pk: int) -> HttpResponse:
    from .models import Experiment

    if request.method == "POST":
        return HttpResponseNotAllowed(["GET", "HEAD"])
    owned = Experiment.objects.filter(owner=request.user)
    experiment = owned.filter(pk=pk, end__isnull=False).first()
    if experiment is None:
        gone = {
            "page": "experiments",
            "heading": "Diesen Versuch gibt es nicht",
            "text": "Vielleicht hast du ihn gelöscht. Deine Versuche stehen oben unter „Versuche“.",
        }
        return render(request, "message.html", gone, status=404)
    today = current_day()
    breaks = spans(request.user, today)
    first = experiment.start - trend.WINDOW * DAY
    loaded = load(
        request.user.get_username(),
        account,
        first,
        experiment.end,
        workouts=True,
        steps=bool(experiment.steps),
    )
    context: dict[str, Any] = {"item": experiment, "last": experiment.end}
    if loaded:
        daily, sessions = loaded.daily, counting(experiment, loaded)
        done = tally(experiment, breaks, today, sessions, loaded.steps)
        plot = weight_plot(daily, (first, experiment.end), experiment, breaks)
        context.update(
            tally=done,
            result=result(experiment, list(owned), daily, sessions, breaks, done),
            weight={"plot": plot, "kinds": kinds(plot)},
        )
    return render(request, "experiment.html", {"page": "experiments", **context})


def page(
    request: HttpRequest, account: dict[str, str], pk: int | None = None
) -> HttpResponse:
    from .models import Break, Experiment, WeightLimit

    if pk is not None:
        return details(request, account, pk)
    today = current_day()
    owner = request.user
    rejected: dict[str, Any] = {}
    if request.method == "POST":
        try:
            action = ACTIONS.get(request.POST.get("action", ""))
            if action is None:
                raise Rejected("Das hat nicht geklappt. Bitte versuch es noch einmal.")
            with transaction.atomic():
                anchor = action(owner, request.POST, today)
            return redirect(f"{reverse('experiments')}#{anchor}")
        except Rejected as error:
            rejected = error.context

    everything = list(
        Experiment.objects.filter(owner=owner)
        .order_by("position", "pk")
        .prefetch_related("checkin_set")
    )
    current = next((e for e in everything if e.start and not e.end), None)
    finished = current is not None and today > due(current)
    breaks = spans(owner, today)
    first = today - 83 * DAY
    if current:
        first = min(first, current.start - trend.WINDOW * DAY)
    loaded = load(
        owner.get_username(),
        account,
        first,
        today,
        workouts=current is not None and bool(finished or current.weekly),
        steps=current is not None and bool(current.steps),
    )
    daily = loaded.daily if loaded else {}
    active = active_context(current, breaks, today, loaded) if current else None
    if active and finished and loaded:
        active["result"] = result(
            current,
            everything,
            daily,
            counting(current, loaded),
            breaks,
            active["tally"],
        )
    saved = WeightLimit.objects.filter(owner=owner).first()
    weight = weight_context(daily, today, current, breaks, saved)

    editing = rejected.get("editing")
    if not rejected and re.fullmatch(
        r"[1-9][0-9]{0,17}", key := request.GET.get("bearbeiten", "")
    ):
        editing = next((e for e in everything if e.pk == int(key) and not e.end), None)
    chosen = request.GET.get("idee")
    idea = None if editing or rejected else IDEAS.get(chosen or "")
    initial = (
        {name: getattr(editing, name) for name in ExperimentForm.base_fields}
        if editing
        else idea or {}
    )
    if saved:
        limits = {
            "base": saved.base,
            "margin": saved.margin,
            "action_text": saved.action,
        }
    else:
        limits = {"base": weight.get("average")}
    context = {
        "page": "experiments",
        "today": today,
        "active": active,
        "offline": loaded is None,
        "weight": weight,
        "saved": saved,
        "queue": [(e, explained(e)) for e in everything if not e.start],
        "past": [
            # The list reads no recorded data.
            (e, None if e.weekly or e.steps else tally(e, breaks, today, []))
            for e in sorted(everything, key=lambda e: e.start or today, reverse=True)
            if e.end
        ],
        "breaks": Break.objects.filter(owner=owner).order_by("-start"),
        "ideas": IDEAS,
        "guideline": S3,
        "idea": idea,
        "form": ExperimentForm(editing, today, initial=initial),
        "break_form": BreakForm(today),
        "limit_form": LimitForm(initial=limits, auto_id="grenze_%s"),
        **rejected,
        "editing": editing,
        "form_open": bool(editing or chosen is not None or "form" in rejected),
    }
    return render(request, "experiments.html", context, status=400 if rejected else 200)
