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
