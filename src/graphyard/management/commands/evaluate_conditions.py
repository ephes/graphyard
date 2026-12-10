from __future__ import annotations

from django.core.management.base import BaseCommand, CommandError

from graphyard.services import evaluate_conditions_once


class Command(BaseCommand):
    help = "Evaluate enabled conditions and persist their status"

    def add_arguments(self, parser) -> None:
        parser.add_argument(
            "--condition-id", type=int, help="Evaluate only one condition"
        )

    def handle(self, *args, **options) -> None:
        condition_id: int | None = options.get("condition_id")

        # SQLite stores signed 64-bit IDs; larger values cannot match a row.
        if condition_id is not None and not -(2**63) <= int(condition_id) < 2**63:
            raise CommandError("No matching enabled condition.")

        run = evaluate_conditions_once(condition_id=condition_id)
        if condition_id is not None and run.total == 0:
            raise CommandError("No matching enabled condition.")
        outcomes = f"published={run.published} superseded={run.superseded}"
        if run.failed:
            self.stdout.write(
                self.style.WARNING(
                    f"Condition evaluation completed with failures ({run.failed}/{run.total}) {outcomes}."
                )
            )
            raise CommandError(f"{run.failed} condition evaluation(s) failed.")
        else:
            self.stdout.write(
                self.style.SUCCESS(
                    f"Condition evaluation completed ({run.total}) {outcomes}."
                )
            )
