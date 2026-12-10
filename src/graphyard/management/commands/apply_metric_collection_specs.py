from __future__ import annotations

import copy
import json
import math
import os
import re
import sqlite3
import stat
import dataclasses
from pathlib import Path
from typing import Any

from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import IntegrityError, OperationalError, router, transaction
from django.db.models import QuerySet
from django.utils import timezone

from graphyard.models import MetricCollectionSpec, MetricCollectionSpecType


MAX_SPEC_FILE_BYTES = 2 * 1024 * 1024
MAX_SPEC_FILE_DEPTH = 64
# Keeps the name lookup below SQLite's bound-parameter limit.
MAX_SPEC_FILE_SPECS = 1_000
# Below the 999 bind parameters of SQLite before 3.32.
SPEC_NAME_LOOKUP_BATCH = 500
DEFINITION_FIELDS = ("enabled", "spec_type", "interval_seconds", "config")
SPEC_FILE_FIELDS = frozenset(("name", *DEFINITION_FIELDS))
APPLY_CONFLICT = "Spec application conflicted; retry the command"
# Backslash and the line separators str.splitlines() honours.
NAME_ESCAPES = re.compile("[\\\\\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029]")


def _display_name(name: str) -> str:
    """Keep one output line per action and distinct names distinct."""
    return NAME_ESCAPES.sub(
        lambda match: match.group(0).encode("unicode_escape").decode("ascii"), name
    )


def _retryable_storage_error(error: OperationalError) -> bool:
    cause = error.__cause__
    sqlite_code = getattr(cause, "sqlite_errorcode", None)
    if isinstance(sqlite_code, int) and (sqlite_code & 0xFF) in (
        sqlite3.SQLITE_BUSY,
        sqlite3.SQLITE_LOCKED,
    ):
        return True
    sqlstate = getattr(cause, "sqlstate", None) or getattr(cause, "pgcode", None)
    return sqlstate in {"40001", "40P01", "55P03"}


def _read_specs_file(path: Path) -> str:
    descriptor = os.open(
        path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    )
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode):
            detail = " (path is a directory)" if stat.S_ISDIR(metadata.st_mode) else ""
            raise CommandError(f"Spec file must be a regular file{detail}: {path}")
        if metadata.st_size > MAX_SPEC_FILE_BYTES:
            raise CommandError(f"Spec file exceeds {MAX_SPEC_FILE_BYTES} bytes: {path}")
        content = bytearray()
        while len(content) <= MAX_SPEC_FILE_BYTES:
            chunk = os.read(
                descriptor, min(65536, MAX_SPEC_FILE_BYTES + 1 - len(content))
            )
            if not chunk:
                final_metadata = os.fstat(descriptor)
                # Inspect the opened inode, not the path: atomic replacement may
                # unlink it (changing ctime) without changing its coherent bytes.
                if len(content) != metadata.st_size or any(
                    getattr(metadata, field) != getattr(final_metadata, field)
                    for field in ("st_dev", "st_ino", "st_size", "st_mtime_ns")
                ):
                    raise CommandError(
                        f"Spec file changed while reading; retry: {path}"
                    )
                return content.decode("utf-8")
            content.extend(chunk)
        raise CommandError(f"Spec file exceeds {MAX_SPEC_FILE_BYTES} bytes: {path}")
    finally:
        os.close(descriptor)


def _refuse_constant(name: str) -> None:
    raise ValueError("non-JSON constant")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    return value


def _unique_spec_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for position, (key, value) in enumerate(pairs, start=1):
        if key in result:
            raise CommandError(f"Duplicate JSON object key at member {position}")
        result[key] = value
    return result


def _load_specs_file(path: Path) -> list[dict[str, Any]]:
    try:
        content = _read_specs_file(path)
    except FileNotFoundError:
        raise CommandError(f"Spec file not found: {path}") from None
    except UnicodeDecodeError:
        raise CommandError(f"Spec file is not valid UTF-8: {path}") from None
    except OSError as err:
        if isinstance(err, IsADirectoryError):
            detail = "path is a directory"
        elif isinstance(err, PermissionError):
            detail = "permission denied"
        else:
            detail = "filesystem read failed"
        raise CommandError(f"Cannot read spec file {path}: {detail}") from None
    except ValueError:
        # For example an embedded NUL byte in the path.
        raise CommandError("Cannot read spec file: invalid path") from None
    try:
        payload = json.loads(
            content,
            object_pairs_hook=_unique_spec_object,
            parse_constant=_refuse_constant,
            parse_float=_finite_float,
        )
    except json.JSONDecodeError as err:
        raise CommandError(
            f"Invalid JSON in {path} at line {err.lineno} column {err.colno}"
        ) from None
    except RecursionError:
        raise CommandError(f"JSON nesting too deep in {path}") from None
    except ValueError as err:
        if str(err).startswith("Exceeds the limit ("):
            raise CommandError(
                f"JSON integer exceeds the decoder limit in {path}"
            ) from None
        raise CommandError(f"Invalid JSON in {path}") from None

    pending = [(payload, 0)]
    while pending:
        value, depth = pending.pop()
        if depth > MAX_SPEC_FILE_DEPTH:
            raise CommandError(f"JSON nesting too deep in {path}")
        if isinstance(value, dict):
            pending.extend((item, depth + 1) for item in value.values())
        elif isinstance(value, list):
            pending.extend((item, depth + 1) for item in value)

    raw_specs: object
    if isinstance(payload, list):
        raw_specs = payload
    elif isinstance(payload, dict):
        raw_specs = payload.get("metric_collection_specs")
    else:
        raw_specs = None

    if not isinstance(raw_specs, list):
        raise CommandError(
            "Spec file must contain a JSON list or an object with a "
            "'metric_collection_specs' list"
        )
    if len(raw_specs) > MAX_SPEC_FILE_SPECS:
        raise CommandError(
            f"Spec definition limit exceeds {MAX_SPEC_FILE_SPECS} in {path}"
        )

    normalized_specs: list[dict[str, Any]] = []
    valid_types = {item[0] for item in MetricCollectionSpecType.CHOICES}
    seen_names: set[str] = set()

    for idx, raw_spec in enumerate(raw_specs):
        if not isinstance(raw_spec, dict):
            raise CommandError(f"Spec at index {idx} must be an object")

        for position, field in enumerate(raw_spec, start=1):
            if field not in SPEC_FILE_FIELDS:
                raise CommandError(
                    f"Spec at index {idx} has an unknown field at member {position}"
                )

        name = raw_spec.get("name")
        if not isinstance(name, str) or not name.strip():
            raise CommandError(f"Spec at index {idx} has invalid name")

        spec_type = raw_spec.get("spec_type")
        if not isinstance(spec_type, str) or spec_type not in valid_types:
            raise CommandError(f"Spec at index {idx} has invalid spec_type")

        interval_seconds = raw_spec.get("interval_seconds", 60)
        if (
            not isinstance(interval_seconds, int)
            or isinstance(interval_seconds, bool)
            or interval_seconds <= 0
        ):
            raise CommandError(f"Spec at index {idx} has invalid interval_seconds")

        enabled = raw_spec.get("enabled", True)
        if not isinstance(enabled, bool):
            raise CommandError(f"Spec at index {idx} has invalid enabled flag")

        config = raw_spec.get("config", {})
        if not isinstance(config, dict):
            raise CommandError(f"Spec at index {idx} has invalid config")

        normalized_name = name.strip()
        if normalized_name in seen_names:
            raise CommandError(f"Spec at index {idx} has a duplicated name in {path}")
        seen_names.add(normalized_name)

        normalized_specs.append(
            {
                "name": normalized_name,
                "enabled": enabled,
                "spec_type": spec_type,
                "interval_seconds": interval_seconds,
                "config": config,
            }
        )

    return normalized_specs


def _validate_spec(spec: MetricCollectionSpec, index: int) -> None:
    try:
        spec.full_clean(validate_unique=False)
        return
    except ValidationError as error:
        # Only publish known field identities. Model messages and params can
        # contain arbitrary config values; even unknown field names are private.
        invalid: list[str] = []
        field_errors = getattr(error, "error_dict", {})
        for field in ("name", *DEFINITION_FIELDS):
            if field not in field_errors:
                continue
            config_fields = []
            if field == "config":
                for key in (
                    "request_timeout_seconds",
                    "total_timeout_seconds",
                    "verify_tls",
                    "follow_redirects",
                    "max_body_bytes",
                ):
                    if any(
                        isinstance(item.message, str)
                        and item.message.startswith(f"config.{key} ")
                        for item in field_errors[field]
                    ):
                        config_fields.append(f"config.{key}")
            invalid.extend(config_fields or [field])
    # Raise outside the handler so no raw ValidationError remains in the chain.
    fields = ", ".join(invalid) or "definition"
    raise CommandError(
        f"Spec at index {index} has invalid {fields} (validation failed)"
    )


@dataclasses.dataclass(frozen=True)
class _PlannedAction:
    """One reconciliation step computed from the desired file and stored rows.

    ``match`` is the captured row identity and definition (including
    ``updated_at``) that a write must still find; ``values`` holds the fields an
    update writes.
    """

    action: str
    name: str
    match: dict[str, Any] = dataclasses.field(default_factory=dict)
    values: dict[str, Any] = dataclasses.field(default_factory=dict)


def _captured_row(spec: MetricCollectionSpec) -> dict[str, Any]:
    return {
        "pk": spec.pk,
        "name": spec.name,
        "updated_at": spec.updated_at,
        **{name: getattr(spec, name) for name in DEFINITION_FIELDS},
    }


def _plan_spec_changes(
    spec_rows: QuerySet[MetricCollectionSpec],
    specs: list[dict[str, Any]],
    *,
    prune: bool,
) -> list[_PlannedAction]:
    """Read stored rows, compare and validate every definition; write nothing.

    Apply and ``--dry-run`` share this plan, so a preview reports the same
    actions, counters and validation failures as an apply on the same rows.
    """
    desired_names = {spec["name"] for spec in specs}
    # Capture definitions once. Prune only rows present in this snapshot;
    # concurrent inserts are left for the next explicit reconciliation.
    if prune:
        existing = {spec.name: spec for spec in spec_rows.all()}
    else:
        # Look names up in batches: up to MAX_SPEC_FILE_SPECS names in one
        # ``name__in`` would exceed SQLite's 999 bind parameters before 3.32,
        # and reading every row would load definitions this run does not touch.
        existing = {}
        names = sorted(desired_names)
        for start in range(0, len(names), SPEC_NAME_LOOKUP_BATCH):
            batch = names[start : start + SPEC_NAME_LOOKUP_BATCH]
            existing.update(
                (spec.name, spec) for spec in spec_rows.filter(name__in=batch)
            )

    plan: list[_PlannedAction] = []
    for index, desired in enumerate(specs):
        spec = existing.get(desired["name"])
        if spec is None:
            spec = MetricCollectionSpec(
                name=desired["name"],
                **{name: desired[name] for name in DEFINITION_FIELDS},
            )
            _validate_spec(spec, index)
            plan.append(
                _PlannedAction(
                    "created",
                    spec.name,
                    values={name: getattr(spec, name) for name in DEFINITION_FIELDS},
                )
            )
            continue

        match = _captured_row(spec)
        # Compare on a copy so the captured row stays as read.
        candidate = copy.copy(spec)
        changed_fields = [
            name for name in DEFINITION_FIELDS if match[name] != desired[name]
        ]
        for name in changed_fields:
            setattr(candidate, name, desired[name])
        if changed_fields and candidate.next_run_time != 0:
            candidate.next_run_time = 0
            changed_fields.append("next_run_time")
        # Unchanged rows are re-validated too, so rows saved before config
        # validation existed are never reported as accepted.
        _validate_spec(candidate, index)
        plan.append(
            _PlannedAction(
                "updated" if changed_fields else "unchanged",
                spec.name,
                match=match,
                values={name: getattr(candidate, name) for name in changed_fields},
            )
        )

    if prune:
        for stale_name, stale_spec in sorted(existing.items()):
            if stale_name not in desired_names:
                plan.append(
                    _PlannedAction(
                        "deleted", stale_name, match=_captured_row(stale_spec)
                    )
                )
    return plan


def _check_planned_action(
    spec_rows: QuerySet[MetricCollectionSpec], step: _PlannedAction
) -> None:
    """Run the conflict checks of ``_execute_planned_action`` without writing."""
    if step.action == "created":
        conflict = spec_rows.filter(name=step.name).exists()
    else:
        conflict = not spec_rows.filter(**step.match).exists()
    if conflict:
        raise CommandError(APPLY_CONFLICT)


def _execute_planned_action(
    spec_rows: QuerySet[MetricCollectionSpec], step: _PlannedAction
) -> None:
    if step.action == "created":
        _, inserted = spec_rows.get_or_create(name=step.name, defaults=step.values)
        if not inserted:
            raise CommandError(APPLY_CONFLICT)
        return
    current = spec_rows.filter(**step.match)
    if step.action == "updated":
        if current.update(**step.values, updated_at=timezone.now()) != 1:
            raise CommandError(APPLY_CONFLICT)
        return
    # Retain the verified row until the operation commits.
    if not current.select_for_update().exists():
        raise CommandError(APPLY_CONFLICT)
    if step.action == "deleted":
        current.delete()


class Command(BaseCommand):
    help = "Create or update MetricCollectionSpec rows from a JSON file"

    def add_arguments(self, parser) -> None:
        parser.add_argument(
            "--file",
            required=True,
            help="Path to a JSON file containing metric collection spec definitions",
        )
        parser.add_argument(
            "--prune",
            action="store_true",
            help=(
                "Delete existing MetricCollectionSpec rows whose names are not present "
                "in the desired file"
            ),
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help=(
                "Read and validate only: print the planned actions and counters, "
                "each line prefixed with 'planned', and write nothing"
            ),
        )

    def handle(self, *args, **options) -> None:
        del args
        path = Path(str(options["file"])).expanduser()
        specs = _load_specs_file(path)
        prune = bool(options["prune"])
        dry_run = bool(options["dry_run"])

        if prune and not specs:
            raise CommandError(
                "Refusing to prune with an empty desired spec set; omit --prune or "
                "provide at least one metric collection spec"
            )

        database = router.db_for_write(MetricCollectionSpec)
        spec_rows = MetricCollectionSpec.objects.using(database)

        try:
            if dry_run:
                # No transaction: SQLite opens it IMMEDIATE, which would take the
                # write lock. The preview reads in autocommit, runs apply's
                # conflict checks as reads and writes nothing; apply plans again
                # from the rows it reads in its own transaction.
                plan = _plan_spec_changes(spec_rows, specs, prune=prune)
                for step in plan:
                    _check_planned_action(spec_rows, step)
            else:
                with transaction.atomic(using=database):
                    plan = _plan_spec_changes(spec_rows, specs, prune=prune)
                    for step in plan:
                        _execute_planned_action(spec_rows, step)

        except (IntegrityError, OperationalError) as err:
            if isinstance(err, OperationalError) and _retryable_storage_error(err):
                raise CommandError(APPLY_CONFLICT) from err
            category = (
                "IntegrityError"
                if isinstance(err, IntegrityError)
                else "OperationalError"
            )
            raise CommandError(f"Spec application storage failure: {category}") from err

        counts = {
            action: 0 for action in ("created", "updated", "unchanged", "deleted")
        }
        for step in plan:
            counts[step.action] += 1
        # Keep this summary line's key=value shape stable for operators and tests.
        # No deploy parses it: ops-deploy services/graphyard discards this output
        # and decides on a re-apply from its own probe of the stored specs.
        # A dry run prints the same lines, each prefixed with "planned ".
        prefix = "planned " if dry_run else ""
        changed = counts["created"] + counts["updated"] + counts["deleted"]
        for step in plan:
            self.stdout.write(f"{prefix}{step.action} {_display_name(step.name)}")
        self.stdout.write(
            f"{prefix}summary total={len(specs)} created={counts['created']} "
            f"updated={counts['updated']} unchanged={counts['unchanged']} "
            f"deleted={counts['deleted']} changed={changed}"
        )
