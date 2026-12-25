from django.conf import settings
from django.db import models


class TrainingGoal(models.Model):
    owner = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    sport = models.CharField(max_length=255)
    kind = models.CharField(max_length=20)
    target = models.DecimalField(max_digits=8, decimal_places=2)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=("owner", "sport", "kind"), name="unique_training_goal"
            ),
            models.CheckConstraint(
                condition=models.Q(target__gt=0), name="positive_goal"
            ),
        ]


class Experiment(models.Model):
    """Planned without a start, running without an end. There are no other states."""

    owner = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    title = models.CharField(max_length=80)
    what = models.CharField(max_length=300, blank=True)
    # Both empty: tick every day. Otherwise the recorded workouts per week or
    # the steps of each day count.
    weekly = models.PositiveSmallIntegerField(null=True)
    steps = models.PositiveIntegerField(null=True)
    strength = models.BooleanField(null=True)  # Only strength counts as a workout.
    days = models.PositiveSmallIntegerField(default=56)
    position = models.PositiveIntegerField(default=0)
    start = models.DateField(null=True)
    end = models.DateField(null=True)  # Last day, inclusive.
    kept = models.BooleanField(null=True)  # The decision at the end.

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=("owner",),
                condition=models.Q(start__isnull=False, end__isnull=True),
                name="one_running_experiment",
            ),
            models.CheckConstraint(
                condition=models.Q(end__isnull=True)
                | models.Q(start__isnull=False, end__gte=models.F("start")),
                name="experiment_end_after_start",
            ),
            models.CheckConstraint(
                condition=models.Q(days__gte=28, days__lte=364), name="experiment_days"
            ),
        ]


class CheckIn(models.Model):
    experiment = models.ForeignKey(Experiment, on_delete=models.CASCADE)
    day = models.DateField()
    done = models.BooleanField()

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=("experiment", "day"), name="one_check_in_per_day"
            )
        ]


class Break(models.Model):
    """Holidays, travel, illness. Belongs to the person, not to one experiment."""

    owner = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    start = models.DateField()
    end = models.DateField(null=True)  # Empty: still going on.

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=("owner",),
                condition=models.Q(end__isnull=True),
                name="one_open_break",
            ),
            models.CheckConstraint(
                condition=models.Q(end__isnull=True)
                | models.Q(end__gte=models.F("start")),
                name="break_end_after_start",
            ),
        ]


class WeightLimit(models.Model):
    """A weight to hold plus a margin. The action is the owner's own wording."""

    owner = models.OneToOneField(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    base = models.DecimalField(max_digits=4, decimal_places=1)
    margin = models.DecimalField(max_digits=3, decimal_places=1, default=2)
    action = models.CharField(max_length=200, blank=True)
