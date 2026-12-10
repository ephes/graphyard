from __future__ import annotations

import json
import math
from sqlite3 import SQLITE_CONSTRAINT_UNIQUE

from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import DatabaseError, IntegrityError, router, transaction

from graphyard.models import ComparisonOperator, ConditionDefinition, SubjectType


def _validate_threshold(name: str, value: float) -> None:
    if not math.isfinite(value):
        raise CommandError(f"{name} must be finite")
    if value < 0 or value > 1:
        raise CommandError(f"{name} must be between 0 and 1 for ratio metrics")


def _is_condition_name_collision(error: IntegrityError) -> bool:
    cause = error.__cause__
    if getattr(cause, "sqlite_errorcode", None) == SQLITE_CONSTRAINT_UNIQUE:
        return str(cause) == "UNIQUE constraint failed: condition_definition.name"

    # PostgreSQL names the inline unique constraint from the initial migration.
    diagnostics = getattr(cause, "diag", None)
    return (
        getattr(diagnostics, "sqlstate", None) == "23505"
        and getattr(diagnostics, "table_name", None) == "condition_definition"
        and getattr(diagnostics, "constraint_name", None)
        == "condition_definition_name_key"
    )


def _apply_definition(
    condition: ConditionDefinition, defaults: dict[str, object]
) -> None:
    for field_name, field_value in defaults.items():
        setattr(condition, field_name, field_value)
    # The locked lookup and the writer's unique name constraint replace
    # Django's router-driven database validation.
    condition.full_clean(validate_unique=False, validate_constraints=False)


def _seed_condition(
    name: str, defaults: dict[str, object], using: str
) -> tuple[ConditionDefinition, bool]:
    with transaction.atomic(using=using):
        locked = (
            ConditionDefinition.objects.using(using)
            .select_for_update()
            .filter(name=name)
        )
        condition = locked.first()
        if condition is None:
            condition = ConditionDefinition(name=name)
            _apply_definition(condition, defaults)
            try:
                # Roll back just the failed insert so the outer transaction
                # can lock and validate the winning row.
                with transaction.atomic(using=using):
                    condition.save(using=using, force_insert=True)
            except IntegrityError as err:
                if not _is_condition_name_collision(err):
                    raise
                condition = locked.first()
                if condition is None:
                    raise
            else:
                return condition, True

        _apply_definition(condition, defaults)
        condition.save(using=using)
        return condition, False


class Command(BaseCommand):
    help = "Create or update a host.filesystem_used_ratio condition for disk usage alerting"

    def add_arguments(self, parser) -> None:
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Preview changes on the write database without saving them",
        )
        parser.add_argument(
            "--host", required=True, help="Host id (for subject and host filter)"
        )
        parser.add_argument(
            "--mountpoint",
            default="/",
            help="Filesystem mountpoint tag filter (default: /)",
        )
        parser.add_argument(
            "--no-mountpoint-filter",
            action="store_true",
            help="Seed condition without a mountpoint tag filter",
        )
        parser.add_argument(
            "--name",
            default="",
            help="Condition name override (default is derived from host/mountpoint)",
        )
        parser.add_argument(
            "--operator",
            choices=[
                ComparisonOperator.GT,
                ComparisonOperator.GTE,
                ComparisonOperator.LT,
                ComparisonOperator.LTE,
            ],
            default=ComparisonOperator.GTE,
            help="Comparison operator (default: gte; lt/lte require warning >= critical)",
        )
        parser.add_argument(
            "--warning-threshold",
            type=float,
            default=0.80,
            help="Warning threshold ratio (default: 0.80)",
        )
        parser.add_argument(
            "--critical-threshold",
            type=float,
            default=0.90,
            help="Critical threshold ratio (default: 0.90)",
        )
        parser.add_argument(
            "--window-minutes",
            type=int,
            default=30,
            help="Evaluation lookback window in minutes (default: 30)",
        )
        parser.add_argument(
            "--breach-minutes",
            type=int,
            default=5,
            help="Required continuous breach duration in minutes (default: 5)",
        )
        parser.add_argument(
            "--stale-after-seconds",
            type=int,
            default=None,
            help=(
                "Per-condition staleness allowance in seconds "
                "(default: the global GRAPHYARD_CONDITION_DATA_STALE_WARNING_SECONDS)"
            ),
        )
        parser.add_argument(
            "--intermittent",
            action="store_true",
            help=(
                "Host is intermittent (for example a sleeping laptop): stale or "
                "missing data reports ok instead of warning"
            ),
        )

    def handle(self, *args, **options) -> None:
        del args
        host: str = str(options["host"]).strip()
        mountpoint: str = str(options["mountpoint"]).strip()
        no_mountpoint_filter: bool = bool(options["no_mountpoint_filter"])
        warning_threshold: float = float(options["warning_threshold"])
        critical_threshold: float = float(options["critical_threshold"])
        window_minutes: int = int(options["window_minutes"])
        breach_minutes: int = int(options["breach_minutes"])
        operator: str = str(options["operator"])
        stale_after_seconds: int | None = options["stale_after_seconds"]
        intermittent: bool = bool(options["intermittent"])

        if not host:
            raise CommandError("--host must not be empty")
        if not no_mountpoint_filter and not mountpoint:
            raise CommandError(
                "--mountpoint must not be empty unless --no-mountpoint-filter is used"
            )
        if window_minutes <= 0:
            raise CommandError("--window-minutes must be greater than 0")
        if breach_minutes <= 0:
            raise CommandError("--breach-minutes must be greater than 0")
        if stale_after_seconds is not None and stale_after_seconds <= 0:
            raise CommandError("--stale-after-seconds must be greater than 0")

        _validate_threshold("warning-threshold", warning_threshold)
        _validate_threshold("critical-threshold", critical_threshold)
        low_value_alert = operator in (ComparisonOperator.LT, ComparisonOperator.LTE)
        if low_value_alert and warning_threshold < critical_threshold:
            raise CommandError(
                "--warning-threshold must be greater than or equal to --critical-threshold"
            )
        if not low_value_alert and warning_threshold > critical_threshold:
            raise CommandError(
                "--warning-threshold must be less than or equal to --critical-threshold"
            )

        name_override = str(options["name"]).strip()
        mountpoint_name = "*" if no_mountpoint_filter else mountpoint
        condition_name = (
            name_override or f"Host filesystem usage ({host} {mountpoint_name})"
        )

        tags_filter = {}
        if not no_mountpoint_filter:
            tags_filter = {"mountpoint": mountpoint}

        defaults: dict[str, object] = {
            "enabled": True,
            "metric_name": "host.filesystem_used_ratio",
            "host_filter": host,
            "subject_type_filter": SubjectType.HOST,
            "subject_id_filter": host,
            "service_filter": "",
            "tags_filter": tags_filter,
            "operator": operator,
            "warning_threshold": warning_threshold,
            "critical_threshold": critical_threshold,
            "window_minutes": window_minutes,
            "breach_minutes": breach_minutes,
            "stale_after_seconds": stale_after_seconds,
            "alert_when_stale": not intermittent,
        }

        try:
            using = router.db_for_write(ConditionDefinition)
            if options["dry_run"]:
                self._preview(condition_name, defaults, using)
                return
            condition, created = _seed_condition(condition_name, defaults, using)
        except (ValidationError, DatabaseError) as err:
            raise CommandError(str(err)) from err

        action = "Created" if created else "Updated"
        self.stdout.write(self.style.SUCCESS(f"{action} condition"))
        self.stdout.write(f"id={condition.id}")
        self.stdout.write(f"name={condition.name}")
        self.stdout.write(f"host={host}")
        self.stdout.write(f"mountpoint={mountpoint_name}")
        self.stdout.write(
            "stale_after_seconds="
            f"{stale_after_seconds if stale_after_seconds is not None else 'default'}"
        )
        self.stdout.write(f"alert_when_stale={'false' if intermittent else 'true'}")

    def _preview(self, name: str, defaults: dict[str, object], using: str) -> None:
        condition = ConditionDefinition.objects.using(using).filter(name=name).first()
        before = {}
        state = "new"
        if condition is None:
            condition = ConditionDefinition(name=name)
        else:
            before = {field: getattr(condition, field) for field in defaults}
            state = "identical"
        _apply_definition(condition, defaults)
        changes = []
        for field, old in before.items():
            new = getattr(condition, field)
            if old != new:
                state = "changed"
                changes.append(f"{field}: {json.dumps(old)} -> {json.dumps(new)}")
        self.stdout.write(f"Dry run: {state} condition {json.dumps(name)}")
        for change in changes:
            self.stdout.write(change)
