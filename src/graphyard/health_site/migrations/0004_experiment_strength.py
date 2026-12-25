from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("health_site", "0003_experiment_steps"),
    ]

    operations = [
        migrations.AddField(
            model_name="experiment",
            name="strength",
            field=models.BooleanField(null=True),
        ),
    ]
