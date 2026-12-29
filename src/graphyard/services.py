from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import batched, pairwise
import json
import logging
import math
import re
import socket
import sqlite3
import threading
import time
from typing import Callable, Iterator, TypeVar

import httpx
from django.conf import settings
from django.db.models import Max, Q, QuerySet, TextField
from django.db.models.functions import Cast
from django.db import OperationalError, connection, connections, router, transaction
from django.utils import timezone

from . import influx
from .condition_duration import validate_condition_duration
from .diagnostics import collector_failure, error_category
from .spec_config import (
    DEFAULT_PAGE_PROBE_MAX_BODY_BYTES,
    SpecConfigError,
    bool_config,
    page_probe_total_timeout_config,
    positive_int_config,
    request_timeout_config,
)
from .models import (
    ComparisonOperator,
    ConditionDefinition,
    HostRegistry,
    IngestToken,
    IngestTokenHostUsage,
    MetricCollectionSpec,
    MetricCollectionSpecType,
    PipelineHeartbeat,
    ServiceRegistry,
    StatusLevel,
    SubjectRegistry,
    SubjectType,
)
from .unifi_json import REFUSED as UNIFI_EVIDENCE_REFUSED
from .unifi_json import UnifiEvidenceError, decode_unifi_json
from .token_scope import canonical_host_identifier

logger = logging.getLogger(__name__)
_subject_mapping_warning_keys: set[str] = set()
# name -> (state, time of its last write, newest observation of that state)
_heartbeat_write_cache: dict[
    str, tuple[tuple[str, str, bool], float, datetime | None]
] = {}
_heartbeat_write_lock = threading.Lock()
_heartbeat_inflight: dict[str, tuple[int, object]] = {}


@dataclass(frozen=True)
class ConditionEvaluation:
    status: str
    message: str
    last_value: float | None
    evaluated_at: datetime


@dataclass(frozen=True)
class ConditionEvaluationRun:
    total: int
    failed: int
    published: int = 0
    superseded: int = 0


@dataclass(frozen=True)
class MetricCollectionSpecRun:
    total: int
    failed: int
    warning: int
    ingested: int
    skipped: int


def _operator_fn(operator_name: str) -> Callable[[float, float], bool]:
    operators: dict[str, Callable[[float, float], bool]] = {
        ComparisonOperator.GT: lambda left, right: left > right,
        ComparisonOperator.GTE: lambda left, right: left >= right,
        ComparisonOperator.LT: lambda left, right: left < right,
        ComparisonOperator.LTE: lambda left, right: left <= right,
    }
    return operators[operator_name]


def _is_breached_for_duration(
    values: list[influx.MetricSample],
    operator_name: str,
    threshold: float,
    breach_minutes: int,
    now_utc: datetime,
    *,
    max_carry_seconds: float | None = None,
) -> bool:
    """Return True when the series breached ``threshold`` for ``breach_minutes``.

    ``values`` must be time-ordered. The breach window is
    ``[now - breach_minutes, now]``. A sample's value is carried forward until
    the next sample, so the last sample *before* the window (the anchor)
    covers the start of the window. The breach holds when the anchor and every
    in-window sample breach. This keeps series sampled less often than once a
    minute (for example every 5 minutes) from flapping depending on where the
    first in-window sample lands.

    Every adjacent gap and the final carry to now must also fit
    ``max_carry_seconds``. The anchor is only used when it is at most that old
    at the window start and must reach the first sample (or now) within that
    lifetime; otherwise use the same initial grace as when no anchor exists.
    A sample exactly at the window start supersedes the anchor. When no
    sample falls inside the window (a breach duration shorter than the
    sampling interval), the anchor alone decides.
    Without a usable anchor (for example a series younger than the window),
    the first in-window sample must lie within one minute of the window start.
    """
    if not values:
        return False

    compare = _operator_fn(operator_name)
    window_start = now_utc - timedelta(minutes=breach_minutes)
    window_values = [sample for sample in values if sample.ts >= window_start]

    # A sample exactly at the window start already covers the boundary, so
    # an earlier sample is superseded and must not be carried forward.
    anchor: influx.MetricSample | None = None
    covers_start = bool(window_values) and window_values[0].ts == window_start
    before = [sample for sample in values if sample.ts < window_start]
    if before and not covers_start and max_carry_seconds is not None:
        candidate = before[-1]
        carry_end = window_values[0].ts if window_values else now_utc
        if (carry_end - candidate.ts).total_seconds() <= max_carry_seconds:
            anchor = candidate

    if anchor is not None:
        # The anchor covers the window up to the first in-window sample, or
        # the whole window when the breach duration is shorter than the
        # sampling interval and no sample falls inside it.
        evaluated = [anchor, *window_values]
    else:
        if not window_values:
            return False
        grace_start = window_start + timedelta(minutes=1)
        if window_values[0].ts > grace_start:
            return False
        evaluated = window_values

    if max_carry_seconds is not None:
        for previous, following in zip(evaluated, evaluated[1:]):
            if (following.ts - previous.ts).total_seconds() > max_carry_seconds:
                return False
        if (now_utc - evaluated[-1].ts).total_seconds() > max_carry_seconds:
            return False
    return all(compare(sample.value, threshold) for sample in evaluated)


_SERIES_DIMENSIONS = (
    "host",
    "service",
    "subject_type",
    "subject_id",
    "source_system",
    "source_instance",
    "source_entity_id",
    "collector_service",
    "collector_host",
)

_STATUS_SEVERITY = {
    StatusLevel.OK: 0,
    StatusLevel.WARNING: 1,
    StatusLevel.CRITICAL: 2,
}

SeriesKey = tuple[tuple[str, str], ...]


def _series_key(sample: influx.MetricSample) -> SeriesKey:
    """Identify the time series a sample belongs to (all tags but time/value)."""
    dimensions: dict[str, str] = {"metric": sample.metric}
    for name in _SERIES_DIMENSIONS:
        value = getattr(sample, name)
        if value is not None and value != "":
            dimensions[name] = str(value)
    for key, value in sample.tags.items():
        dimensions.setdefault(str(key), str(value))
    return tuple(sorted(dimensions.items()))


def _group_samples_by_series(
    samples: list[influx.MetricSample],
) -> dict[SeriesKey, list[influx.MetricSample]]:
    grouped: dict[SeriesKey, list[influx.MetricSample]] = {}
    for sample in samples:
        grouped.setdefault(_series_key(sample), []).append(sample)
    for series_samples in grouped.values():
        series_samples.sort(key=lambda item: item.ts)
        if any(
            a.ts == b.ts and a.value != b.value for a, b in pairwise(series_samples)
        ):
            raise ValueError("Conflicting values for same series and timestamp")
    return grouped


def _series_label(keys: Collection[SeriesKey], selected: SeriesKey) -> str:
    """Visit present dimensions once and format only the selected series."""
    dimensions: dict[str, tuple[str, int, bool]] = {}
    for key in keys:
        for name, value in key:
            first, count, differs = dimensions.get(name, (value, 0, False))
            dimensions[name] = first, count + 1, differs or value != first
    varying = sorted(
        name
        for name, (_, count, differs) in dimensions.items()
        if count != len(keys) or differs
    )
    names = varying or sorted(name for name in dimensions if name != "metric")
    values = dict(selected)
    return ", ".join(
        f"{json.dumps(name, ensure_ascii=False)}="
        f"{json.dumps(values.get(name), ensure_ascii=False)}"
        for name in names
    )


def _evaluate_series(
    condition: ConditionDefinition,
    samples: list[influx.MetricSample],
    now_utc: datetime,
) -> tuple[str, str, float]:
    """Evaluate one time-ordered series; returns (status, message, last_value)."""
    latest = samples[-1]
    stale_seconds = int((now_utc - latest.ts).total_seconds())
    if stale_seconds > condition.stale_limit_seconds():
        if not condition.alert_when_stale:
            return (
                StatusLevel.OK,
                f"Latest sample is stale ({stale_seconds}s old), "
                "not alerting (intermittent)",
                latest.value,
            )
        return (
            StatusLevel.WARNING,
            f"Latest sample is stale ({stale_seconds}s old)",
            latest.value,
        )

    if condition.critical_threshold is not None and _is_breached_for_duration(
        samples,
        condition.operator,
        condition.critical_threshold,
        condition.breach_minutes,
        now_utc,
        max_carry_seconds=settings.CONDITION_DATA_STALE_WARNING_SECONDS,
    ):
        return (
            StatusLevel.CRITICAL,
            (
                f"{condition.metric_name} {condition.operator} "
                f"{condition.critical_threshold} for {condition.breach_minutes}m"
            ),
            latest.value,
        )

    if condition.warning_threshold is not None and _is_breached_for_duration(
        samples,
        condition.operator,
        condition.warning_threshold,
        condition.breach_minutes,
        now_utc,
        max_carry_seconds=settings.CONDITION_DATA_STALE_WARNING_SECONDS,
    ):
        return (
            StatusLevel.WARNING,
            (
                f"{condition.metric_name} {condition.operator} "
                f"{condition.warning_threshold} for {condition.breach_minutes}m"
            ),
            latest.value,
        )

    return StatusLevel.OK, "Condition is within thresholds", latest.value


def evaluate_condition(
    condition: ConditionDefinition,
    *,
    now: datetime | None = None,
) -> ConditionEvaluation:
    """Evaluate a condition per matching time series.

    Each series (distinct tag set) is checked for staleness and threshold
    breaches on its own; the condition takes the worst series status. With
    several series, the message names the series that decided the status and
    ``last_value`` comes from that series.
    """
    validate_condition_duration(condition.window_minutes)
    validate_condition_duration(condition.breach_minutes)
    now_utc = (now or datetime.now(UTC)).astimezone(UTC)
    samples = influx.query_condition_window(condition, now=now_utc)

    if not samples:
        if not condition.alert_when_stale:
            return ConditionEvaluation(
                status=StatusLevel.OK,
                message=(
                    "No samples available in condition window, "
                    "not alerting (intermittent)"
                ),
                last_value=None,
                evaluated_at=now_utc,
            )
        return ConditionEvaluation(
            status=StatusLevel.WARNING,
            message="No samples available in condition window",
            last_value=None,
            evaluated_at=now_utc,
        )

    grouped = _group_samples_by_series(samples)
    total = len(grouped)
    not_ok = 0
    worst: tuple[tuple[int, datetime, SeriesKey], str, str, float] | None = None
    newest_healthy: tuple[tuple[datetime, SeriesKey], str, float] | None = None
    for key, series in grouped.items():
        latest = series[-1].ts
        status, message, last_value = _evaluate_series(condition, series, now_utc)
        if status == StatusLevel.OK:
            healthy_rank = (latest, key)
            if newest_healthy is None or healthy_rank > newest_healthy[0]:
                newest_healthy = (healthy_rank, message, last_value)
        else:
            not_ok += 1
            # Prefer higher severity, then the oldest latest sample, then the
            # smallest structural series key.
            alert_rank = (-_STATUS_SEVERITY[status], latest, key)
            if worst is None or alert_rank < worst[0]:
                worst = (alert_rank, status, message, last_value)

    if worst is None:
        assert newest_healthy is not None  # Nonempty input produced a healthy series.
        _, message, last_value = newest_healthy
        status = StatusLevel.OK
        if total > 1:
            message = f"{message} ({total} series)"
    else:
        (_, _, key), status, message, last_value = worst
        if total > 1:
            message = f"{message} [series: {_series_label(grouped.keys(), key)}]"
            message += f" ({not_ok} of {total} series not OK)"

    return ConditionEvaluation(
        status=status,
        message=message,
        last_value=last_value,
        evaluated_at=now_utc,
    )


_CONDITION_DEFINITION_FIELDS = (
    "enabled",
    "metric_name",
    "host_filter",
    "service_filter",
    "subject_type_filter",
    "subject_id_filter",
    "tags_filter_text",
    "operator",
    "warning_threshold",
    "critical_threshold",
    "window_minutes",
    "breach_minutes",
    "stale_after_seconds",
    "alert_when_stale",
)


def _publish_condition_result(
    condition_id: int, attempted_at: datetime, *, definition: dict, **fields
) -> bool:
    """Publish only if no equally new or newer attempt has already finished.

    Failed attempts advance the watermark too, retaining the previous value.
    Deleted conditions and superseded publications are harmless no-ops.
    """
    return bool(
        ConditionDefinition.objects.alias(
            tags_filter_text=Cast("tags_filter", TextField())
        )
        .filter(pk=condition_id, enabled=True)
        .filter(**definition)
        .filter(Q(last_evaluated__isnull=True) | Q(last_evaluated__lt=attempted_at))
        .update(last_evaluated=attempted_at, **fields)
    )


_CONDITION_SCAN_BATCH_SIZE = 100


def _scan_condition_definitions(
    queryset: QuerySet[ConditionDefinition],
) -> Iterator[ConditionDefinition]:
    # Use the immutable key as the cursor. Finish each read before evaluation
    # and publication so SQLite never writes through an open scan cursor.
    upper_pk = queryset.aggregate(upper_pk=Max("pk"))["upper_pk"]
    if upper_pk is None:
        return
    queryset = queryset.filter(pk__lte=upper_pk).order_by("pk")
    page = queryset
    while batch := list(page[:_CONDITION_SCAN_BATCH_SIZE]):
        yield from batch
        if len(batch) < _CONDITION_SCAN_BATCH_SIZE:
            return
        page = queryset.filter(pk__gt=batch[-1].pk)


def evaluate_conditions_once(
    *,
    condition_id: int | None = None,
) -> ConditionEvaluationRun:
    queryset = (
        ConditionDefinition.objects.using(router.db_for_write(ConditionDefinition))
        .annotate(tags_filter_text=Cast("tags_filter", TextField()))
        .filter(enabled=True)
    )
    conditions = (
        _scan_condition_definitions(queryset)
        if condition_id is None
        else queryset.filter(pk=condition_id)
    )

    total = 0
    failed = 0
    published = 0
    superseded = 0

    for condition in conditions:
        total += 1
        definition = {
            field: getattr(condition, field) for field in _CONDITION_DEFINITION_FIELDS
        }
        attempted_at = timezone.now()
        stage = "evaluation"
        try:
            result = evaluate_condition(condition, now=attempted_at)
            stage = "publication"
            if _publish_condition_result(
                condition.pk,
                attempted_at,
                definition=definition,
                status=result.status,
                message=result.message,
                last_value=result.last_value,
            ):
                published += 1
            else:
                superseded += 1
        except Exception as err:  # noqa: BLE001
            failed += 1
            category = error_category(err)
            failure_published = False
            try:
                failure_published = _publish_condition_result(
                    condition.pk,
                    attempted_at,
                    definition=definition,
                    status=StatusLevel.CRITICAL,
                    message=f"evaluation error: {category}",
                )
            except Exception:  # noqa: BLE001
                # A failed fallback publication must not stop later conditions.
                pass
            try:
                logger.error(
                    "Condition failure condition_id=%s stage=%s category=%s failure_published=%s",
                    condition.pk,
                    stage,
                    category,
                    str(failure_published).lower(),
                    extra={
                        "condition_id": condition.pk,
                        "stage": stage,
                        "category": category,
                    },
                )
            except Exception:  # noqa: BLE001
                # A broken logging handler must not suppress later results or the heartbeat.
                pass

    if condition_id is None:
        heartbeat_status = StatusLevel.OK if failed == 0 else StatusLevel.WARNING
        record_heartbeat(
            "condition_evaluator",
            status=heartbeat_status,
            last_error="" if failed == 0 else f"{failed} condition(s) failed",
            details={
                "evaluated": total,
                "failed": failed,
                "published": published,
                "superseded": superseded,
            },
            success=failed == 0,
        )

    return ConditionEvaluationRun(
        total=total, failed=failed, published=published, superseded=superseded
    )


def _warn_subject_mapping_once(key: str, message: str, *args: object) -> None:
    if key in _subject_mapping_warning_keys:
        return
    _subject_mapping_warning_keys.add(key)
    logger.warning(message, *args)


def _entity_name_slug(entity_id: str) -> str:
    normalized = entity_id.strip().lower()
    for prefix in ("sensor.", "binary_sensor."):
        if normalized.startswith(prefix):
            normalized = normalized[len(prefix) :]
            break
    return influx.normalize_subject_id(normalized)


def _resolve_subject_mapping(
    *,
    spec: MetricCollectionSpec,
    entity_id: str,
) -> tuple[str, str] | None:
    if not isinstance(spec.config, dict):
        return None

    subject_mapping = spec.config.get("subject_mapping")
    if subject_mapping is None:
        _warn_subject_mapping_once(
            f"{spec.name}:missing",
            "Spec %s missing config.subject_mapping; using default entity_name_slug mapping",
            spec.name,
        )
        return (SubjectType.ENVIRONMENT_SENSOR, _entity_name_slug(entity_id))

    if not isinstance(subject_mapping, dict):
        _warn_subject_mapping_once(
            f"{spec.name}:invalid_type",
            "Spec %s has invalid config.subject_mapping type=%s; using default mapping",
            spec.name,
            type(subject_mapping).__name__,
        )
        return (SubjectType.ENVIRONMENT_SENSOR, _entity_name_slug(entity_id))

    rules = subject_mapping.get("rules", [])
    if isinstance(rules, list):
        for index, rule in enumerate(rules):
            if not isinstance(rule, dict):
                logger.warning(
                    "Spec %s subject_mapping.rules[%s] is not an object; skipping",
                    spec.name,
                    index,
                )
                continue
            pattern_raw = str(rule.get("match_entity_id_regex", "")).strip()
            if not pattern_raw:
                continue
            try:
                pattern = re.compile(pattern_raw)
            except re.error as err:
                logger.warning(
                    "Spec %s has invalid subject mapping regex at rules[%s]: %s",
                    spec.name,
                    index,
                    err,
                )
                continue
            if pattern.fullmatch(entity_id) is None:
                continue

            subject_type = str(rule.get("subject_type", "")).strip().lower()
            if subject_type not in SubjectType.ALL:
                _warn_subject_mapping_once(
                    f"{spec.name}:rule:{index}:unknown_subject_type:{subject_type}",
                    "Spec %s subject mapping rules[%s] has unknown subject_type=%s",
                    spec.name,
                    index,
                    subject_type,
                )
                continue
            template = rule.get("subject_id_template")
            if not isinstance(template, str) or not template.strip():
                logger.warning(
                    "Spec %s subject mapping rules[%s] matched %s but has no static subject_id_template",
                    spec.name,
                    index,
                    entity_id,
                )
                return None
            try:
                subject_id = influx.normalize_subject_id(template)
            except ValueError as err:
                logger.warning(
                    "Spec %s subject mapping rules[%s] produced invalid subject_id for %s: %s",
                    spec.name,
                    index,
                    entity_id,
                    err,
                )
                return None
            return (subject_type, subject_id)

    default_mapping = subject_mapping.get("default", {})
    if not isinstance(default_mapping, dict):
        _warn_subject_mapping_once(
            f"{spec.name}:invalid_default",
            "Spec %s has invalid subject_mapping.default; using fallback",
            spec.name,
        )
        default_mapping = {}

    subject_type = (
        str(default_mapping.get("subject_type", SubjectType.ENVIRONMENT_SENSOR))
        .strip()
        .lower()
    )
    if subject_type not in SubjectType.ALL:
        _warn_subject_mapping_once(
            f"{spec.name}:unknown_default_subject_type:{subject_type}",
            "Spec %s has unknown default subject_type=%s; using %s",
            spec.name,
            subject_type,
            SubjectType.ENVIRONMENT_SENSOR,
        )
        subject_type = SubjectType.ENVIRONMENT_SENSOR
    subject_id_from = str(default_mapping.get("subject_id_from", "entity_name_slug"))
    if subject_id_from != "entity_name_slug":
        _warn_subject_mapping_once(
            f"{spec.name}:unsupported_subject_id_from:{subject_id_from}",
            "Spec %s has unsupported subject_id_from=%s; using entity_name_slug",
            spec.name,
            subject_id_from,
        )
    return (subject_type, _entity_name_slug(entity_id))


def _resolve_home_assistant_metric_mapping(
    *,
    spec: MetricCollectionSpec,
    entity_id: str,
    metric_name: str,
    value: float,
) -> tuple[str, float, dict[str, str]]:
    config = spec.config if isinstance(spec.config, dict) else {}
    metric_mapping = config.get("metric_mapping")
    if not isinstance(metric_mapping, dict):
        return metric_name, value, {}

    rules = metric_mapping.get("rules", [])
    if not isinstance(rules, list):
        _warn_subject_mapping_once(
            f"{spec.name}:invalid_metric_mapping_rules",
            "Spec %s has invalid config.metric_mapping.rules type=%s; ignoring metric mapping",
            spec.name,
            type(rules).__name__,
        )
        return metric_name, value, {}

    for index, rule in enumerate(rules):
        if not isinstance(rule, dict):
            _warn_subject_mapping_once(
                f"{spec.name}:invalid_metric_mapping_rule:{index}",
                "Spec %s metric_mapping.rules[%s] is not an object; skipping",
                spec.name,
                index,
            )
            continue

        pattern_raw = str(rule.get("match_entity_id_regex", "")).strip()
        if not pattern_raw:
            _warn_subject_mapping_once(
                f"{spec.name}:missing_metric_mapping_regex:{index}",
                "Spec %s metric_mapping.rules[%s] missing match_entity_id_regex; skipping",
                spec.name,
                index,
            )
            continue

        try:
            pattern = re.compile(pattern_raw)
        except re.error as err:
            _warn_subject_mapping_once(
                f"{spec.name}:invalid_metric_mapping_regex:{index}",
                "Spec %s metric_mapping.rules[%s] invalid regex %s: %s",
                spec.name,
                index,
                pattern_raw,
                err,
            )
            continue

        if pattern.search(entity_id) is None:
            continue

        mapped_metric_name = str(rule.get("metric_name", metric_name)).strip()
        if not mapped_metric_name:
            mapped_metric_name = metric_name

        multiplier_raw = rule.get("value_multiplier", 1)
        try:
            if isinstance(multiplier_raw, bool):
                raise TypeError
            multiplier = float(multiplier_raw)
        except (TypeError, ValueError):
            _warn_subject_mapping_once(
                f"{spec.name}:invalid_metric_mapping_multiplier:{index}",
                "Spec %s metric_mapping.rules[%s] has invalid value_multiplier=%r; using 1",
                spec.name,
                index,
                multiplier_raw,
            )
            multiplier = 1.0

        extra_tags_raw = rule.get("extra_tags", {})
        if isinstance(extra_tags_raw, dict):
            extra_tags = {str(key): str(item) for key, item in extra_tags_raw.items()}
        else:
            _warn_subject_mapping_once(
                f"{spec.name}:invalid_metric_mapping_tags:{index}",
                "Spec %s metric_mapping.rules[%s] has invalid extra_tags type=%s; ignoring",
                spec.name,
                index,
                type(extra_tags_raw).__name__,
            )
            extra_tags = {}

        return mapped_metric_name, value * multiplier, extra_tags

    return metric_name, value, {}


def _normalize_home_assistant_sensor_state(
    payload: dict[str, object],
    *,
    spec: MetricCollectionSpec,
    metric_name_override: str = "",
    extra_tags: dict[str, str] | None = None,
) -> influx.MetricPoint | None:
    entity_id = str(payload.get("entity_id", "")).strip()
    if not entity_id:
        return None

    state_value = payload.get("state")
    if state_value is None:
        return None
    try:
        value = influx.parse_finite_float(state_value)
    except (TypeError, ValueError):
        return None

    updated_raw = payload.get("last_updated")
    ts = datetime.now(UTC)
    if not isinstance(updated_raw, (list, dict)) and updated_raw:
        normalized = str(updated_raw).replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            ts = parsed.astimezone(UTC)
        except ValueError:
            ts = datetime.now(UTC)

    attributes = payload.get("attributes") or {}
    if not isinstance(attributes, dict):
        attributes = {}

    resolved_subject = _resolve_subject_mapping(spec=spec, entity_id=entity_id)
    if resolved_subject is None:
        logger.warning(
            "Spec %s failed subject resolution for entity_id=%s",
            spec.name,
            entity_id,
        )
        return None
    subject_type, subject_id = resolved_subject

    config = spec.config if isinstance(spec.config, dict) else {}
    source_system = str(config.get("source_system", "homeassistant")).strip().lower()
    source_instance = str(config.get("source_instance", "default")).strip() or "default"

    # Keep legacy defaults but allow canonical collector fields.
    legacy_host_id = (
        str(config.get("host_id", "homeassistant")).strip() or "homeassistant"
    )
    legacy_service_id = (
        str(config.get("service_id", "homeassistant")).strip() or "homeassistant"
    )
    collector_service = (
        str(config.get("collector_service", "graphyard-agent")).strip()
        or "graphyard-agent"
    )
    collector_host = str(config.get("collector_host", legacy_host_id)).strip()
    if not collector_host:
        collector_host = legacy_host_id

    metric_name = metric_name_override or f"ha.{entity_id.replace(' ', '_')}"
    metric_name, value, mapped_tags = _resolve_home_assistant_metric_mapping(
        spec=spec,
        entity_id=entity_id,
        metric_name=metric_name,
        value=value,
    )
    if not math.isfinite(value):
        # A finite reading times value_multiplier can overflow to inf/NaN.
        return None

    tags: dict[str, str] = {"entity_id": entity_id}
    if extra_tags:
        tags.update(extra_tags)
    if mapped_tags:
        tags.update(mapped_tags)

    unit = attributes.get("unit_of_measurement")
    if unit is not None:
        tags["unit"] = str(unit)

    device_class = attributes.get("device_class")
    if device_class is not None:
        tags["device_class"] = str(device_class)

    host_compat: str | None = None
    try:
        normalized_legacy_host = influx.normalize_subject_id(legacy_host_id)
    except ValueError:
        normalized_legacy_host = ""
    if subject_type == SubjectType.HOST and subject_id == normalized_legacy_host:
        host_compat = normalized_legacy_host

    return influx.MetricPoint(
        ts=ts,
        metric=metric_name,
        value=value,
        subject_type=subject_type,
        subject_id=subject_id,
        source_system=source_system,
        source_instance=source_instance,
        source_entity_id=entity_id,
        collector_service=collector_service,
        collector_host=collector_host,
        host=host_compat,
        service=legacy_service_id,
        tags=tags,
    )


def _resolve_json_path(payload: object, path: str) -> object | None:
    if path == "$":
        return payload

    if not path.startswith("$."):
        return None

    parts = [part for part in path[2:].split(".") if part]
    current: object = payload
    for part in parts:
        if isinstance(current, dict):
            if part not in current:
                return None
            current = current[part]
            continue

        if isinstance(current, list) and part.isdecimal():
            index = int(part)
            if index < 0 or index >= len(current):
                return None
            current = current[index]
            continue

        return None

    return current


class _CollectionOwnershipLost(BaseException):
    """The due claim was lost; the collector must not publish.

    A ``BaseException`` so executor-level ``except Exception`` isolation cannot
    turn it into an ordinary collector failure.
    """


# Per-thread live due claim: ``lost`` is set by the renewal thread.
_collection_ownership = threading.local()

# Due claims last ``clamp(interval, MIN, MAX)`` seconds and are renewed every
# third of that while the collector runs (the Rust agent's contract).
COLLECTION_LEASE_MIN_SECONDS = 3
COLLECTION_LEASE_MAX_SECONDS = 300


def _collection_lease_seconds(interval: int) -> int:
    return min(
        max(interval, COLLECTION_LEASE_MIN_SECONDS), COLLECTION_LEASE_MAX_SECONDS
    )


def _ensure_collection_ownership() -> None:
    lost = getattr(_collection_ownership, "lost", None)
    if lost is not None and lost.is_set():
        raise _CollectionOwnershipLost


def _publish_collected_points(points: list[influx.MetricPoint]) -> int:
    """Write collected points and touch the registry while still the owner."""
    _ensure_collection_ownership()
    written = influx.write_points(points)
    touch_registry_from_points(points)
    return written


def _execute_home_assistant_sensor_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    if not isinstance(spec.config, dict):
        return StatusLevel.CRITICAL, 0, 0, "config must be an object"

    base_url = str(spec.config.get("base_url", "")).rstrip("/")
    access_token = str(spec.config.get("access_token", ""))
    entity_id = str(spec.config.get("entity_id", "")).strip()

    if not base_url:
        return StatusLevel.CRITICAL, 0, 0, "config.base_url is required"
    if not access_token:
        return StatusLevel.CRITICAL, 0, 0, "config.access_token is required"
    if not entity_id:
        return StatusLevel.CRITICAL, 0, 0, "config.entity_id is required"

    metric_name = str(spec.config.get("metric_name", ""))
    timeout_seconds = request_timeout_config(spec.config)
    total_timeout_seconds = page_probe_total_timeout_config(
        spec.config, timeout_seconds
    )
    max_body_bytes = positive_int_config(
        spec.config, "max_body_bytes", DEFAULT_PAGE_PROBE_MAX_BODY_BYTES
    )
    verify_tls = bool_config(spec.config, "verify_tls", True)

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }

    try:
        client = httpx.Client(
            timeout=timeout_seconds, headers=headers, verify=verify_tls
        )
        url = f"{base_url}/api/states/{entity_id}"
        state_payload = _run_http_with_deadline(
            client,
            url=url,
            operation=lambda cancellation: _read_http_json(
                client, url, max_body_bytes, cancellation
            ),
            total_timeout_seconds=total_timeout_seconds,
        )
        if not isinstance(state_payload, dict):
            return StatusLevel.WARNING, 0, 1, "invalid JSON payload"

        point = _normalize_home_assistant_sensor_state(
            state_payload,
            spec=spec,
            metric_name_override=metric_name,
            extra_tags={"spec_name": spec.name},
        )
        if point is None:
            return (
                StatusLevel.WARNING,
                0,
                1,
                "state payload not numeric or mapping failed",
            )

        written = _publish_collected_points([point])
        return StatusLevel.OK, written, 0, ""
    except Exception as err:  # noqa: BLE001
        return StatusLevel.CRITICAL, 0, 0, collector_failure(err)


def _execute_home_assistant_env_scan_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    if not isinstance(spec.config, dict):
        return StatusLevel.CRITICAL, 0, 0, "config must be an object"

    base_url = str(spec.config.get("base_url", "")).rstrip("/")
    access_token = str(spec.config.get("access_token", ""))
    if not base_url:
        return StatusLevel.CRITICAL, 0, 0, "config.base_url is required"
    if not access_token:
        return StatusLevel.CRITICAL, 0, 0, "config.access_token is required"

    metric_prefix = str(spec.config.get("metric_prefix", "ha."))
    timeout_seconds = request_timeout_config(spec.config)
    total_timeout_seconds = page_probe_total_timeout_config(
        spec.config, timeout_seconds
    )
    max_body_bytes = positive_int_config(
        spec.config, "max_body_bytes", DEFAULT_PAGE_PROBE_MAX_BODY_BYTES
    )
    verify_tls = bool_config(spec.config, "verify_tls", True)

    include_device_classes = spec.config.get(
        "include_device_classes", ["temperature", "humidity"]
    )
    if not isinstance(include_device_classes, list):
        include_device_classes = ["temperature", "humidity"]
    include_device_classes_set = {
        str(item).strip().lower() for item in include_device_classes
    }

    entity_regex_value = str(
        spec.config.get("entity_id_regex", "(temperature|humidity)")
    )
    try:
        entity_pattern = re.compile(entity_regex_value, re.IGNORECASE)
    except re.error as err:
        return StatusLevel.CRITICAL, 0, 0, f"invalid entity_id_regex: {err}"

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }

    try:
        client = httpx.Client(
            timeout=timeout_seconds, headers=headers, verify=verify_tls
        )
        url = f"{base_url}/api/states"
        payload = _run_http_with_deadline(
            client,
            url=url,
            operation=lambda cancellation: _read_http_json(
                client, url, max_body_bytes, cancellation
            ),
            total_timeout_seconds=total_timeout_seconds,
        )

        if not isinstance(payload, list):
            return StatusLevel.CRITICAL, 0, 0, "states response is not a list"

        points: list[influx.MetricPoint] = []
        skipped = 0
        for item in payload:
            if not isinstance(item, dict):
                continue
            entity_id = item.get("entity_id")
            if not isinstance(entity_id, str) or not (
                entity_id.startswith("sensor.")
                or entity_id.startswith("binary_sensor.")
            ):
                continue

            attributes = item.get("attributes")
            if not isinstance(attributes, dict):
                attributes = {}
            device_class = str(attributes.get("device_class", "")).lower()

            include = False
            if device_class and device_class in include_device_classes_set:
                include = True
            elif entity_pattern.search(entity_id):
                include = True

            if not include:
                continue

            point = _normalize_home_assistant_sensor_state(
                item,
                spec=spec,
                metric_name_override=f"{metric_prefix}{entity_id}",
                extra_tags={"spec_name": spec.name},
            )
            if point is None:
                skipped += 1
                continue
            points.append(point)

        if not points:
            return StatusLevel.WARNING, 0, skipped, "no matching numeric states"

        written = _publish_collected_points(points)
        return StatusLevel.OK, written, skipped, ""
    except Exception as err:  # noqa: BLE001
        return StatusLevel.CRITICAL, 0, 0, collector_failure(err)


def _execute_http_json_metric_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    if not isinstance(spec.config, dict):
        return StatusLevel.CRITICAL, 0, 0, "config must be an object"

    url = str(spec.config.get("url", "")).strip()
    metric_path = str(spec.config.get("metric_path", "")).strip()
    metric_name = str(spec.config.get("metric_name", "")).strip()
    host_id = str(spec.config.get("host_id", "external"))
    service_id_raw = str(spec.config.get("service_id", "")).strip()
    subject_type = str(spec.config.get("subject_type", SubjectType.SERVICE)).strip()
    subject_id_raw = str(
        spec.config.get("subject_id", service_id_raw or host_id or "external")
    ).strip()
    source_system = str(spec.config.get("source_system", "http")).strip()
    source_instance = str(spec.config.get("source_instance", "default")).strip()
    source_entity_id = str(spec.config.get("source_entity_id", "")).strip()
    collector_service = str(
        spec.config.get("collector_service", service_id_raw or "graphyard-agent")
    ).strip()
    collector_host = str(
        spec.config.get("collector_host", host_id or "external")
    ).strip()
    timeout_seconds = request_timeout_config(spec.config)
    total_timeout_seconds = page_probe_total_timeout_config(
        spec.config, timeout_seconds
    )
    max_body_bytes = positive_int_config(
        spec.config, "max_body_bytes", DEFAULT_PAGE_PROBE_MAX_BODY_BYTES
    )
    verify_tls = bool_config(spec.config, "verify_tls", True)

    if not url:
        return StatusLevel.CRITICAL, 0, 0, "config.url is required"
    if not metric_path:
        return StatusLevel.CRITICAL, 0, 0, "config.metric_path is required"
    if not metric_name:
        return StatusLevel.CRITICAL, 0, 0, "config.metric_name is required"

    tags: dict[str, str] = {"spec_name": spec.name}
    configured_tags = spec.config.get("tags", {})
    if isinstance(configured_tags, dict):
        for key, value in configured_tags.items():
            tag_key = str(key)
            if tag_key != "spec_name":
                tags[tag_key] = str(value)

    headers = {"Accept": "application/json"}
    bearer_token = str(spec.config.get("bearer_token", "")).strip()
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"

    basic_username = str(spec.config.get("basic_username", "")).strip()
    basic_password = str(spec.config.get("basic_password", "")).strip()
    auth = (
        httpx.BasicAuth(basic_username, basic_password)
        if basic_username and basic_password
        else None
    )

    try:
        client = httpx.Client(
            timeout=timeout_seconds,
            headers=headers,
            verify=verify_tls,
            auth=auth,
        )
        payload = _run_http_with_deadline(
            client,
            url=url,
            operation=lambda cancellation: _read_http_json(
                client,
                url,
                max_body_bytes,
                cancellation,
            ),
            total_timeout_seconds=total_timeout_seconds,
        )

        raw_value = _resolve_json_path(payload, metric_path)
        if raw_value is None:
            return (
                StatusLevel.WARNING,
                0,
                1,
                f"metric_path not found: {metric_path}",
            )

        try:
            metric_value = influx.parse_finite_float(raw_value)
        except (TypeError, ValueError):
            return StatusLevel.WARNING, 0, 1, "metric value is not a finite number"

        point = influx.MetricPoint(
            ts=datetime.now(UTC),
            metric=metric_name,
            value=metric_value,
            subject_type=subject_type,
            subject_id=subject_id_raw,
            source_system=source_system,
            source_instance=source_instance or "default",
            source_entity_id=source_entity_id or None,
            collector_service=collector_service or "graphyard-agent",
            collector_host=collector_host or host_id or "external",
            host=host_id if subject_type.strip().lower() == SubjectType.HOST else None,
            service=service_id_raw or None,
            tags=tags,
        )
        written = _publish_collected_points([point])
        return StatusLevel.OK, written, 0, ""
    except Exception as err:  # noqa: BLE001
        return StatusLevel.CRITICAL, 0, 0, collector_failure(err)


def _page_probe_source_identity(url: str, explicit: str) -> str:
    if explicit:
        return explicit
    try:
        parsed = httpx.URL(url)
        if not parsed.is_absolute_url:
            return "invalid_url"
        if parsed.query:
            raise ValueError(
                "page probes with query parameters require config.source_entity_id"
            )
        return str(
            parsed.copy_with(username=None, password=None, query=None, fragment=None)
        )
    except httpx.InvalidURL:
        return "invalid_url"


def _build_http_page_probe_point(
    *,
    ts: datetime,
    metric: str,
    value: float,
    subject_id: str,
    service_id: str,
    source_system: str,
    source_instance: str,
    collector_service: str,
    collector_host: str,
    source_entity_id: str,
    tags: dict[str, str],
) -> influx.MetricPoint:
    return influx.MetricPoint(
        ts=ts,
        metric=metric,
        value=value,
        subject_type=SubjectType.SERVICE,
        subject_id=subject_id,
        source_system=source_system,
        source_instance=source_instance,
        source_entity_id=source_entity_id,
        collector_service=collector_service,
        collector_host=collector_host,
        service=service_id,
        tags=dict(tags),
    )


class _PageProbeLimitExceeded(Exception):
    """The page probe response body exceeded its size cap."""


class _PageProbeDeadlineExceeded(Exception):
    """The whole page probe ran past its total deadline."""


class _PageProbeCancelled(Exception):
    """The worker noticed that the caller gave up on this probe."""


# After the deadline the caller cancels the probe and waits at most this long
# for the worker thread to notice and exit.
_PAGE_PROBE_CLOSE_JOIN_SECONDS = 1.0
# Workers that outlive that join (for example stuck in a blocking DNS lookup)
# are tracked. While this many are still running, new probes fail fast instead
# of starting another thread.
_PAGE_PROBE_MAX_ABANDONED_WORKERS = 4

_abandoned_page_probe_workers: set[threading.Thread] = set()
_abandoned_page_probe_workers_lock = threading.Lock()


class _PageProbeCancellation:
    """Cooperative cancellation of one page probe, using public APIs only.

    ``trace`` is installed as httpx's documented ``trace`` request extension.
    httpcore calls it around each connection phase from the worker thread, so
    it sees every network stream the probe opens (``connect_tcp`` and
    ``start_tls`` return values). ``cancel`` runs in the caller at the
    deadline: it shuts down the sockets of the streams seen so far, which
    wakes a blocked read, and makes any later trace event (for example a
    connect that only completes after a slow DNS lookup) close its new stream
    and abort the worker before it sends anything.
    """

    def __init__(self, total_timeout_seconds: float | None = None) -> None:
        self._total_timeout_seconds = total_timeout_seconds
        self._deadline = (
            time.monotonic() + total_timeout_seconds
            if total_timeout_seconds is not None
            else None
        )
        self._lock = threading.Lock()
        self._cancelled = False
        self._streams: list[object] = []

    def check(self) -> None:
        if self._deadline is not None and time.monotonic() >= self._deadline:
            raise _PageProbeDeadlineExceeded(
                f"HTTP collector exceeded total_timeout_seconds={self._total_timeout_seconds:g}"
            )
        if self._cancelled:
            raise _PageProbeCancelled("HTTP collector cancelled at its deadline")

    def trace(self, event_name: str, info: dict[str, object]) -> None:
        if event_name.endswith(("connect_tcp.complete", "start_tls.complete")):
            stream = info.get("return_value")
            if stream is not None:
                with self._lock:
                    if not self._cancelled:
                        self._streams.append(stream)
                        return
                close = getattr(stream, "close", None)
                if callable(close):
                    close()
        self.check()

    def cancel(self) -> None:
        with self._lock:
            self._cancelled = True
            streams = list(self._streams)
        for stream in streams:
            get_extra_info = getattr(stream, "get_extra_info", None)
            sock = get_extra_info("socket") if callable(get_extra_info) else None
            shutdown = getattr(sock, "shutdown", None)
            if callable(shutdown):
                try:
                    shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


@dataclass(frozen=True)
class _PageProbeResult:
    ttfb_seconds: float
    total_seconds: float
    status_code: int
    redirect_count: int


def _run_http_page_probe(
    client: httpx.Client,
    *,
    url: str,
    max_body_bytes: int,
    follow_redirects: bool,
    cancellation: _PageProbeCancellation,
) -> _PageProbeResult:
    # Redirects are followed by hand: httpx reads redirect bodies in full
    # before yielding the final response, which would bypass the byte cap.
    with client:
        started_at = time.perf_counter()
        body_bytes = 0
        redirect_count = 0
        request = client.build_request("GET", url)
        while True:
            cancellation.check()
            request.extensions["trace"] = cancellation.trace
            response = client.send(request, stream=True, follow_redirects=False)
            try:
                headers_received_at = time.perf_counter()
                for chunk in response.iter_bytes():
                    cancellation.check()
                    body_bytes += len(chunk)
                    del chunk
                    if body_bytes > max_body_bytes:
                        raise _PageProbeLimitExceeded(
                            f"response body exceeded max_body_bytes={max_body_bytes}"
                        )
            finally:
                response.close()
            next_request = response.next_request
            if not follow_redirects or next_request is None:
                break
            redirect_count += 1
            if redirect_count > client.max_redirects:
                raise httpx.TooManyRedirects(
                    "Exceeded maximum allowed redirects.", request=request
                )
            request = next_request
        # TTFB is measured to the final response headers. With
        # follow_redirects=true, redirect round-trips are intentionally
        # included in this end-to-end value.
        return _PageProbeResult(
            ttfb_seconds=headers_received_at - started_at,
            total_seconds=time.perf_counter() - started_at,
            status_code=response.status_code,
            redirect_count=redirect_count,
        )


def _live_abandoned_page_probe_workers() -> int:
    with _abandoned_page_probe_workers_lock:
        for thread in [t for t in _abandoned_page_probe_workers if not t.is_alive()]:
            _abandoned_page_probe_workers.discard(thread)
        return len(_abandoned_page_probe_workers)


def _run_http_page_probe_with_deadline(
    client: httpx.Client,
    *,
    url: str,
    max_body_bytes: int,
    follow_redirects: bool,
    total_timeout_seconds: float,
) -> _PageProbeResult:
    """Run the probe in a worker thread and give up at a wall-clock deadline.

    httpx's timeouts bound each connect, write and read, so an endpoint that
    drips one byte per read never trips them. The worker runs the whole probe
    (DNS, connect, TLS, headers, body, redirects). If it is still running at
    the deadline, the caller cancels it (see ``_PageProbeCancellation``),
    closes the client through its public ``close()``, waits briefly for the
    worker to exit and records a deadline failure. The worker is a daemon
    thread that only talks HTTP; it never writes metrics. A worker that is
    still alive after that wait is tracked, and at most
    ``_PAGE_PROBE_MAX_ABANDONED_WORKERS`` of them may exist at once.
    """
    return _run_http_with_deadline(
        client,
        url=url,
        operation=lambda cancellation: _run_http_page_probe(
            client,
            url=url,
            max_body_bytes=max_body_bytes,
            follow_redirects=follow_redirects,
            cancellation=cancellation,
        ),
        total_timeout_seconds=total_timeout_seconds,
    )


_HTTPResult = TypeVar("_HTTPResult")


def _read_http_json(
    client: httpx.Client,
    url: str,
    max_body_bytes: int,
    cancellation: _PageProbeCancellation,
) -> object:
    with client:
        request = client.build_request("GET", url)
        request.extensions["trace"] = cancellation.trace
        cancellation.check()
        response = client.send(request, stream=True, follow_redirects=False)
        try:
            response.raise_for_status()
            body = bytearray()
            for chunk in response.iter_bytes():
                cancellation.check()
                if len(body) + len(chunk) > max_body_bytes:
                    raise _PageProbeLimitExceeded(
                        f"response body exceeded max_body_bytes={max_body_bytes}"
                    )
                body.extend(chunk)
            cancellation.check()
            payload = json.loads(body)
            cancellation.check()
            return payload
        finally:
            response.close()


def _run_http_with_deadline(
    client: httpx.Client,
    *,
    url: str,
    operation: Callable[[_PageProbeCancellation], _HTTPResult],
    total_timeout_seconds: float,
) -> _HTTPResult:
    """Bound an HTTP-only worker using shared cancellation and worker limits."""
    abandoned = _live_abandoned_page_probe_workers()
    if abandoned >= _PAGE_PROBE_MAX_ABANDONED_WORKERS:
        client.close()
        raise _PageProbeDeadlineExceeded(
            f"{abandoned} earlier HTTP collectors are still running past "
            "total_timeout_seconds; not starting another"
        )

    cancellation = _PageProbeCancellation(total_timeout_seconds)
    results: list[_HTTPResult] = []
    errors: list[BaseException] = []

    def _worker() -> None:
        try:
            results.append(operation(cancellation))
        except BaseException as err:  # noqa: BLE001 - handed to the caller
            errors.append(err)

    worker = threading.Thread(target=_worker, name="graphyard-page-probe", daemon=True)
    worker.start()
    worker.join(timeout=total_timeout_seconds)
    if worker.is_alive():
        cancellation.cancel()
        try:
            client.close()
        except Exception:  # noqa: BLE001 - best effort, the deadline wins
            logger.debug("closing a timed-out page probe client failed")
        worker.join(timeout=_PAGE_PROBE_CLOSE_JOIN_SECONDS)
        if worker.is_alive():
            with _abandoned_page_probe_workers_lock:
                _abandoned_page_probe_workers.add(worker)
            logger.warning("HTTP collector worker still running after cancellation")
        raise _PageProbeDeadlineExceeded(
            f"HTTP collector exceeded total_timeout_seconds={total_timeout_seconds:g}"
        )
    if errors:
        raise errors[0]
    return results[0]


def _execute_http_page_probe_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    if not isinstance(spec.config, dict):
        return StatusLevel.CRITICAL, 0, 0, "config must be an object"

    url = str(spec.config.get("url", "")).strip()
    subject_id = str(spec.config.get("subject_id", "")).strip()
    service_id = str(spec.config.get("service_id", subject_id)).strip()
    source_system = str(spec.config.get("source_system", "http_probe")).strip()
    source_instance = str(spec.config.get("source_instance", "public_web")).strip()
    collector_service = str(
        spec.config.get("collector_service", "graphyard-agent")
    ).strip()
    collector_host = str(spec.config.get("collector_host", "external")).strip()
    timeout_seconds = request_timeout_config(spec.config)
    total_timeout_seconds = page_probe_total_timeout_config(
        spec.config, timeout_seconds
    )
    max_body_bytes = positive_int_config(
        spec.config, "max_body_bytes", DEFAULT_PAGE_PROBE_MAX_BODY_BYTES
    )
    verify_tls = bool_config(spec.config, "verify_tls", True)
    follow_redirects = bool_config(spec.config, "follow_redirects", True)

    if not url:
        return StatusLevel.CRITICAL, 0, 0, "config.url is required"
    if not subject_id:
        return StatusLevel.CRITICAL, 0, 0, "config.subject_id is required"

    tags: dict[str, str] = {
        "spec_name": spec.name,
        "http_method": "get",
    }
    configured_tags = spec.config.get("tags", {})
    if isinstance(configured_tags, dict):
        tags.update({str(key): str(value) for key, value in configured_tags.items()})

    try:
        source_identity = _page_probe_source_identity(
            url, str(spec.config.get("source_entity_id", "")).strip()
        )
    except ValueError:
        return (
            StatusLevel.CRITICAL,
            0,
            0,
            "page probes with query parameters require config.source_entity_id",
        )
    if len(source_identity) > 256 or any(
        ord(c) < 32 or 127 <= ord(c) <= 159 for c in source_identity
    ):
        return StatusLevel.CRITICAL, 0, 0, "invalid page probe source identity"

    normalized_source_system = source_system or "http_probe"
    normalized_source_instance = source_instance or "public_web"
    normalized_collector_service = collector_service or "graphyard-agent"
    normalized_collector_host = collector_host or "external"

    def _point(*, ts: datetime, metric: str, value: float) -> influx.MetricPoint:
        return _build_http_page_probe_point(
            ts=ts,
            metric=metric,
            value=value,
            subject_id=subject_id,
            service_id=service_id,
            source_system=normalized_source_system,
            source_instance=normalized_source_instance,
            collector_service=normalized_collector_service,
            collector_host=normalized_collector_host,
            source_entity_id=source_identity,
            tags=tags,
        )

    try:
        client = httpx.Client(
            timeout=timeout_seconds,
            verify=verify_tls,
            follow_redirects=False,
        )
        probe = _run_http_page_probe_with_deadline(
            client,
            url=url,
            max_body_bytes=max_body_bytes,
            follow_redirects=follow_redirects,
            total_timeout_seconds=total_timeout_seconds,
        )
        ttfb_seconds = probe.ttfb_seconds
        total_seconds = probe.total_seconds
        status_code = probe.status_code
        redirect_count = probe.redirect_count

        now = datetime.now(UTC)
        success_value = 1.0 if 200 <= status_code < 400 else 0.0
        points = [
            _point(
                ts=now,
                metric="service.http_page_ttfb_seconds",
                value=ttfb_seconds,
            ),
            _point(
                ts=now,
                metric="service.http_page_total_seconds",
                value=total_seconds,
            ),
            _point(
                ts=now,
                metric="service.http_page_status_code",
                value=float(status_code),
            ),
            _point(
                ts=now,
                metric="service.http_page_success",
                value=success_value,
            ),
            _point(
                ts=now,
                metric="service.http_page_redirect_count",
                value=float(redirect_count),
            ),
        ]
        written = _publish_collected_points(points)
        if success_value == 1.0:
            return StatusLevel.OK, written, 0, ""
        return StatusLevel.WARNING, written, 0, f"unexpected status code: {status_code}"
    except (
        httpx.HTTPError,
        _PageProbeLimitExceeded,
        _PageProbeDeadlineExceeded,
    ) as err:
        now = datetime.now(UTC)
        points = [
            _point(
                ts=now,
                metric="service.http_page_status_code",
                value=0.0,
            ),
            _point(
                ts=now,
                metric="service.http_page_success",
                value=0.0,
            ),
        ]
        written = _publish_collected_points(points)
        return StatusLevel.WARNING, written, 0, collector_failure(err)
    except Exception as err:  # noqa: BLE001
        return StatusLevel.CRITICAL, 0, 0, collector_failure(err)


UNIFI_DEVICE_NOT_FOUND = "configured UniFi device not found"
UNIFI_DEVICE_AMBIGUOUS = (
    "configured UniFi device is ambiguous; set a unique config.device_mac"
)


def _find_unifi_device(
    devices: list[object],
    *,
    device_name: str,
    device_mac: str,
) -> tuple[dict[str, object] | None, str]:
    """Select exactly one device, or return ``(None, warning)``.

    A configured MAC is authoritative: only exact (stripped, lower-cased) MAC
    matches are eligible and the name is not consulted. Without a MAC the
    stripped name must match exactly one device. Several matches are refused
    instead of picking whichever the controller listed first.
    """
    normalized_mac = device_mac.strip().lower()
    normalized_name = device_name.strip()
    items = [item for item in devices if isinstance(item, dict)]
    if normalized_mac:
        matches = [
            item
            for item in items
            if str(item.get("mac", "")).strip().lower() == normalized_mac
        ]
    elif normalized_name:
        matches = [
            item
            for item in items
            if str(item.get("name", "")).strip() == normalized_name
        ]
    else:
        matches = []
    if len(matches) == 1:
        return matches[0], ""
    if matches:
        return None, UNIFI_DEVICE_AMBIGUOUS
    return None, UNIFI_DEVICE_NOT_FOUND


def _resolve_unifi_interface_stats(
    device: dict[str, object],
    *,
    interface_selector: str,
) -> tuple[dict[str, object], dict[str, str]]:
    selector = interface_selector.strip() or "uplink"
    selector_lower = selector.lower()
    port_table_raw = device.get("port_table")
    port_table = port_table_raw if isinstance(port_table_raw, list) else []

    if selector_lower == "uplink":
        uplink_raw = device.get("uplink")
        if not isinstance(uplink_raw, dict):
            raise ValueError("device uplink stats missing")

        tags: dict[str, str] = {"traffic_scope": "uplink"}
        interface_name = str(uplink_raw.get("name", "")).strip()
        if interface_name:
            tags["interface"] = interface_name
        port_idx_raw = uplink_raw.get("port_idx")
        if port_idx_raw is None:
            port_idx_raw = uplink_raw.get("num_port")
        if port_idx_raw is not None:
            if type(port_idx_raw) is not int or port_idx_raw < 0:
                raise ValueError("UniFi port index must be a nonnegative integer")
            tags["port_idx"] = str(port_idx_raw)
            matches = [
                port
                for port in port_table
                if isinstance(port, dict)
                and type(port.get("port_idx")) is int
                and port["port_idx"] == port_idx_raw
            ]
            if len(matches) > 1:
                raise ValueError("UniFi uplink port metadata must be unique")
            if matches:
                port_name = str(matches[0].get("name", "")).strip()
                if port_name:
                    tags["port_name"] = port_name
        speed_raw = uplink_raw.get("speed")
        if speed_raw is not None:
            tags["speed_mbps"] = str(speed_raw)
        return uplink_raw, tags

    if selector_lower.startswith("port_idx:"):
        raw_port_idx = selector.split(":", 1)[1].strip()
        if not raw_port_idx.isascii() or not raw_port_idx.isdigit():
            raise ValueError(f"invalid port_idx selector: {selector}")
        target_port_idx = int(raw_port_idx)
        matches = [
            port
            for port in port_table
            if isinstance(port, dict)
            and type(port.get("port_idx")) is int
            and port["port_idx"] == target_port_idx
        ]
        if len(matches) != 1:
            raise ValueError("UniFi port selection must match exactly one interface")
        port = matches[0]
        tags = {"traffic_scope": "port", "port_idx": str(target_port_idx)}
        port_name = str(port.get("name", "")).strip()
        if port_name:
            tags["port_name"] = port_name
        speed_raw = port.get("speed")
        if speed_raw is not None:
            tags["speed_mbps"] = str(speed_raw)
        return port, tags

    if selector_lower.startswith("port_name:"):
        target_name = selector.split(":", 1)[1].strip()
        if not target_name:
            raise ValueError(f"invalid port_name selector: {selector}")
        matches = [
            port
            for port in port_table
            if isinstance(port, dict)
            and str(port.get("name", "")).strip() == target_name
        ]
        if len(matches) != 1:
            raise ValueError("UniFi port selection must match exactly one interface")
        port = matches[0]
        tags = {"traffic_scope": "port", "port_name": target_name}
        port_idx_raw = port.get("port_idx")
        if port_idx_raw is not None:
            if type(port_idx_raw) is not int or port_idx_raw < 0:
                raise ValueError("UniFi port index must be a nonnegative integer")
            tags["port_idx"] = str(port_idx_raw)
        speed_raw = port.get("speed")
        if speed_raw is not None:
            tags["speed_mbps"] = str(speed_raw)
        return port, tags

    raise ValueError(f"unsupported interface_selector: {selector}")


def _unifi_response_summary(
    resp: httpx.Response,
    *,
    redactions: tuple[str, ...] = (),
) -> str:
    text = resp.text
    if not text:
        return ""
    for value in redactions:
        # Avoid making short/common usernames unreadable; password fields in JSON
        # bodies are still redacted structurally below.
        if value and len(value) >= 4:
            text = text.replace(value, "<redacted>")
    text = re.sub(
        r'("password"\s*:\s*")[^"]*(")',
        r"\1<redacted>\2",
        text,
        flags=re.IGNORECASE,
    )
    return " ".join(text.split())[:240]


def _unifi_response_error(
    resp: httpx.Response,
    *,
    endpoint: str,
    redactions: tuple[str, ...] = (),
) -> str:
    summary = _unifi_response_summary(resp, redactions=redactions)
    message = f"{endpoint} returned HTTP {resp.status_code}"
    if summary:
        message = f"{message}: {summary}"
    return message


def _unifi_login_response_ok(resp: httpx.Response) -> bool:
    if not 200 <= resp.status_code < 300:
        return False

    try:
        payload = decode_unifi_json(resp.content)
    except UnifiEvidenceError:
        raise ValueError(UNIFI_EVIDENCE_REFUSED) from None
    except ValueError:
        return True

    if not isinstance(payload, dict):
        return True
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        return True
    return str(meta.get("rc", "ok")).lower() == "ok"


def _unifi_origin(url: httpx.URL) -> tuple[str, str, int | None]:
    return url.scheme, url.host, url.port


def _guard_unifi_origin(base_url: str) -> Callable[[httpx.Request], None]:
    if "?" in base_url or "#" in base_url:
        raise ValueError("UniFi controller URL must not contain query or fragment")
    origin = httpx.URL(base_url)
    if origin.scheme not in {"http", "https"} or not origin.host:
        raise ValueError("UniFi controller URL must be absolute HTTP or HTTPS")

    def guard(request: httpx.Request) -> None:
        if _unifi_origin(request.url) != _unifi_origin(origin):
            raise ValueError("UniFi redirect outside controller origin refused")

    return guard


def _unifi_request(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    remaining: list[int],
    max_body_bytes: int,
    cancellation: _PageProbeCancellation,
    payload: dict | None = None,
) -> httpx.Response:
    request = client.build_request(
        method,
        url,
        headers=headers,
        json=payload,
    )
    guard = _guard_unifi_origin(url)
    for _ in range(client.max_redirects + 1):
        cancellation.check()
        request.extensions["trace"] = cancellation.trace
        response = client.send(request, stream=True, follow_redirects=False)
        try:
            next_request = response.next_request
            if next_request is not None:
                guard(next_request)
            if response.headers.get(
                "content-encoding", "identity"
            ).strip().lower() not in {"", "identity"}:
                raise ValueError("UniFi compressed response refused")
            body = bytearray()
            for chunk in response.iter_bytes():
                cancellation.check()
                if len(chunk) > remaining[0]:
                    raise _PageProbeLimitExceeded(
                        f"response body exceeded max_body_bytes={max_body_bytes}"
                    )
                remaining[0] -= len(chunk)
                body.extend(chunk)
            cancellation.check()
            if next_request is None:
                return httpx.Response(
                    response.status_code,
                    headers=response.headers,
                    content=bytes(body),
                    request=response.request,
                )
            request = next_request
        finally:
            response.close()
    raise httpx.TooManyRedirects("Exceeded maximum allowed redirects.")


def _read_unifi_devices(
    client: httpx.Client,
    *,
    base_url: str,
    username: str,
    password: str,
    auth_mode: str,
    site_id: str,
    max_body_bytes: int,
    cancellation: _PageProbeCancellation,
) -> object:
    with client:
        remaining = [max_body_bytes]
        api_prefix, headers = _login_to_unifi(
            client,
            base_url=base_url,
            username=username,
            password=password,
            auth_mode=auth_mode,
            remaining=remaining,
            max_body_bytes=max_body_bytes,
            cancellation=cancellation,
        )
        endpoint = f"{api_prefix}/s/{site_id}/stat/device"
        response = _unifi_request(
            client,
            "GET",
            f"{base_url}{endpoint}",
            headers=headers,
            remaining=remaining,
            max_body_bytes=max_body_bytes,
            cancellation=cancellation,
        )
        if not 200 <= response.status_code < 300:
            raise ValueError(
                _unifi_response_error(
                    response, endpoint=endpoint, redactions=(username, password)
                )
            )
        try:
            payload = decode_unifi_json(response.content)
        except UnifiEvidenceError:
            raise ValueError(UNIFI_EVIDENCE_REFUSED) from None
        cancellation.check()
        return payload


def _login_to_unifi(
    client: httpx.Client,
    *,
    base_url: str,
    username: str,
    password: str,
    auth_mode: str,
    remaining: list[int],
    max_body_bytes: int,
    cancellation: _PageProbeCancellation,
) -> tuple[str, dict[str, str]]:
    attempts: list[tuple[str, str, str, dict[str, object]]] = []
    if auth_mode in {"auto", "legacy"}:
        attempts.append(
            (
                "legacy",
                "/api/login",
                "/api",
                {"username": username, "password": password, "remember": True},
            )
        )
    if auth_mode in {"auto", "unifi_os"}:
        attempts.append(
            (
                "unifi_os",
                "/api/auth/login",
                "/proxy/network/api",
                {"username": username, "password": password, "remember": True},
            )
        )

    if not attempts:
        raise ValueError(f"unsupported UniFi auth_mode: {auth_mode}")

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    errors: list[str] = []
    for mode_name, login_path, api_prefix, payload in attempts:
        login_resp = _unifi_request(
            client,
            "POST",
            f"{base_url}{login_path}",
            headers=headers,
            payload=payload,
            remaining=remaining,
            max_body_bytes=max_body_bytes,
            cancellation=cancellation,
        )
        if _unifi_login_response_ok(login_resp):
            csrf_token = login_resp.headers.get("x-csrf-token", "").strip()
            request_headers = {"Accept": "application/json"}
            if csrf_token:
                request_headers["x-csrf-token"] = csrf_token
            return api_prefix, request_headers
        errors.append(
            f"{mode_name} "
            f"{_unifi_response_error(login_resp, endpoint=login_path, redactions=(username, password))}"
        )

    raise ValueError("UniFi login failed; attempts: " + "; ".join(errors))


def _execute_unifi_device_traffic_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    if not isinstance(spec.config, dict):
        return StatusLevel.CRITICAL, 0, 0, "config must be an object"

    base_url = str(spec.config.get("base_url", "")).rstrip("/")
    username = str(spec.config.get("username", "")).strip()
    password = str(spec.config.get("password", "")).strip()
    site_id = str(spec.config.get("site_id", "default")).strip() or "default"
    device_name = str(spec.config.get("device_name", "")).strip()
    device_mac = str(spec.config.get("device_mac", "")).strip()
    interface_selector = str(spec.config.get("interface_selector", "uplink")).strip()
    subject_type = (
        str(spec.config.get("subject_type", SubjectType.NETWORK_DEVICE)).strip()
        or SubjectType.NETWORK_DEVICE
    )
    subject_id = str(spec.config.get("subject_id", "")).strip()
    source_system = str(spec.config.get("source_system", "unifi")).strip() or "unifi"
    source_instance = (
        str(spec.config.get("source_instance", site_id)).strip() or site_id
    )
    service_id_raw = str(spec.config.get("service_id", "unifi")).strip() or "unifi"
    collector_service = (
        str(spec.config.get("collector_service", "graphyard-agent")).strip()
        or "graphyard-agent"
    )
    collector_host = str(spec.config.get("collector_host", "macmini")).strip()
    timeout_seconds = request_timeout_config(spec.config)
    total_timeout_seconds = page_probe_total_timeout_config(
        spec.config, timeout_seconds
    )
    max_body_bytes = positive_int_config(
        spec.config, "max_body_bytes", DEFAULT_PAGE_PROBE_MAX_BODY_BYTES
    )
    verify_tls = bool_config(spec.config, "verify_tls", True)
    auth_mode = str(spec.config.get("auth_mode", "auto")).strip().lower() or "auto"
    receive_metric_name = str(
        spec.config.get(
            "receive_metric_name", "network_device.network_receive_bytes_per_second"
        )
    ).strip()
    transmit_metric_name = str(
        spec.config.get(
            "transmit_metric_name",
            "network_device.network_transmit_bytes_per_second",
        )
    ).strip()

    if not base_url:
        return StatusLevel.CRITICAL, 0, 0, "config.base_url is required"
    if not username:
        return StatusLevel.CRITICAL, 0, 0, "config.username is required"
    if not password:
        return StatusLevel.CRITICAL, 0, 0, "config.password is required"
    if not (device_name or device_mac):
        return (
            StatusLevel.CRITICAL,
            0,
            0,
            "config.device_name or config.device_mac is required",
        )
    if not subject_id:
        return StatusLevel.CRITICAL, 0, 0, "config.subject_id is required"

    try:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", site_id) or site_id in {".", ".."}:
            raise ValueError("UniFi site_id must be one unreserved path component")
        client = httpx.Client(
            timeout=timeout_seconds,
            verify=verify_tls,
            follow_redirects=False,
            headers={"Accept-Encoding": "identity"},
            event_hooks={"request": [_guard_unifi_origin(base_url)]},
        )
        payload = _run_http_with_deadline(
            client,
            url=base_url,
            total_timeout_seconds=total_timeout_seconds,
            operation=lambda cancellation: _read_unifi_devices(
                client,
                base_url=base_url,
                username=username,
                password=password,
                auth_mode=auth_mode,
                site_id=site_id,
                max_body_bytes=max_body_bytes,
                cancellation=cancellation,
            ),
        )

        if not isinstance(payload, dict):
            return StatusLevel.CRITICAL, 0, 0, "device response is not an object"

        devices = payload.get("data")
        if not isinstance(devices, list):
            return StatusLevel.CRITICAL, 0, 0, "device response missing data list"

        device, device_warning = _find_unifi_device(
            devices,
            device_name=device_name,
            device_mac=device_mac,
        )
        if device is None:
            return StatusLevel.WARNING, 0, 1, device_warning

        interface_stats, interface_tags = _resolve_unifi_interface_stats(
            device,
            interface_selector=interface_selector,
        )

        device_mac_value = str(device.get("mac", "")).strip().lower()
        base_tags = {
            "device_class": "data_rate",
            "spec_name": spec.name,
        }
        base_tags.update(interface_tags)
        if device_mac_value:
            base_tags["device_mac"] = device_mac_value

        points: list[influx.MetricPoint] = []
        skipped = 0
        now = datetime.now(UTC)

        metric_specs = [
            (
                receive_metric_name,
                "rx_bytes-r",
                {"traffic_direction": "receive"},
            ),
            (
                transmit_metric_name,
                "tx_bytes-r",
                {"traffic_direction": "transmit"},
            ),
        ]
        for metric_name, field_name, direction_tags in metric_specs:
            raw_value = interface_stats.get(field_name)
            try:
                metric_value = influx.parse_finite_float(raw_value)
                if metric_value < 0:
                    raise ValueError("negative traffic rate")
            except (TypeError, ValueError):
                skipped += 1
                continue
            tags = dict(base_tags)
            tags.update(direction_tags)
            points.append(
                influx.MetricPoint(
                    ts=now,
                    metric=metric_name,
                    value=metric_value,
                    subject_type=subject_type,
                    subject_id=subject_id,
                    source_system=source_system,
                    source_instance=source_instance,
                    collector_service=collector_service,
                    collector_host=collector_host or "macmini",
                    service=service_id_raw,
                    source_entity_id=device_mac_value or None,
                    tags=tags,
                )
            )

        if not points:
            return StatusLevel.WARNING, 0, skipped, "no numeric traffic values found"

        written = _publish_collected_points(points)
        if skipped:
            return StatusLevel.WARNING, written, skipped, "incomplete traffic values"
        return StatusLevel.OK, written, skipped, ""
    except Exception as err:  # noqa: BLE001
        return StatusLevel.CRITICAL, 0, 0, collector_failure(err)


def _run_single_metric_collection_spec(
    spec: MetricCollectionSpec,
) -> tuple[str, int, int, str]:
    executor = _SPEC_EXECUTORS.get(spec.spec_type)
    if executor is None:
        return StatusLevel.CRITICAL, 0, 0, f"unsupported spec_type: {spec.spec_type}"
    try:
        return executor(spec)
    except SpecConfigError as err:
        return StatusLevel.CRITICAL, 0, 0, str(err)
    except Exception as err:
        # Isolate collectors: one spec's bug or malformed config must not stop
        # the specs after it, or keep its own schedule stuck on "due".
        logger.error(
            "Collector failure spec_id=%s category=%s", spec.pk, error_category(err)
        )
        return (
            StatusLevel.CRITICAL,
            0,
            0,
            collector_failure(err),
        )


_SPEC_EXECUTORS: dict[
    str, Callable[[MetricCollectionSpec], tuple[str, int, int, str]]
] = {
    MetricCollectionSpecType.HOME_ASSISTANT_SENSOR: _execute_home_assistant_sensor_spec,
    MetricCollectionSpecType.HOME_ASSISTANT_ENV_SCAN: _execute_home_assistant_env_scan_spec,
    MetricCollectionSpecType.HTTP_JSON_METRIC: _execute_http_json_metric_spec,
    MetricCollectionSpecType.HTTP_PAGE_PROBE: _execute_http_page_probe_spec,
    MetricCollectionSpecType.UNIFI_DEVICE_TRAFFIC: _execute_unifi_device_traffic_spec,
}


_COLLECTION_DEFINITION_FIELDS = (
    "name",
    "spec_type",
    "interval_seconds",
    "config_text",
)


def _definition_queryset():
    return MetricCollectionSpec.objects.alias(config_text=Cast("config", TextField()))


def _claim_due_collection_spec(
    spec_id: int,
    expected_due: int,
    now_ts: int,
    claim_until: int,
    definition: dict,
) -> bool:
    """Claim the due slot only for the definition the caller will execute.

    An edit between load and claim leaves the row due, so the next run
    collects with the current URL, credentials and config instead.
    """
    return bool(
        _definition_queryset()
        .filter(
            pk=spec_id,
            enabled=True,
            next_run_time=expected_due,
            next_run_time__lte=now_ts,
        )
        .filter(**definition)
        .update(next_run_time=claim_until)
    )


def _finish_due_collection_spec(
    spec_id: int, expected_schedule: int, *, definition: dict, **fields
) -> bool:
    """Publish only for the captured definition and scheduling owner."""
    return bool(
        _definition_queryset()
        .filter(pk=spec_id, enabled=True, next_run_time=expected_schedule)
        .filter(**definition)
        .update(**fields)
    )


def _renew_collection_claim(
    spec_id: int, expected_schedule: int, until: int, definition: dict
) -> bool:
    """Extend only the exact live claim of the captured definition."""
    return bool(
        _definition_queryset()
        .filter(pk=spec_id, enabled=True, next_run_time=expected_schedule)
        .filter(**definition)
        .update(next_run_time=until)
    )


class _CollectionLease:
    """Keep one due claim alive while its collector runs (Rust ``runs.rs``).

    A daemon thread renews the exact claim every third of the lease. When a
    renewal is refused (superseded, edited, disabled, deleted) or fails, the
    claim counts as lost: publication raises ``_CollectionOwnershipLost`` and
    completion is skipped. A dead process stops renewing, so recovery stays
    bounded by one lease.
    """

    def __init__(
        self, spec_id: int, definition: dict, until: int, lease_seconds: int
    ) -> None:
        self.spec_id = spec_id
        self.definition = definition
        self.until = until
        self.lease_seconds = lease_seconds
        self.lost = threading.Event()
        self._stop = threading.Event()
        self._previous: threading.Event | None = None
        self._thread = threading.Thread(
            target=self._renew_until_stopped,
            name=f"graphyard-collection-lease-{spec_id}",
            daemon=True,
        )

    def __enter__(self) -> _CollectionLease:
        self._previous = getattr(_collection_ownership, "lost", None)
        _collection_ownership.lost = self.lost
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._stop.set()
        self._thread.join()
        _collection_ownership.lost = self._previous

    def _renew(self, renewed: int) -> bool:
        # Retry only transient SQLite lock contention, like heartbeat writes;
        # any other failure counts as a lost claim.
        for delay in (0.05, 0.1, None):
            try:
                return _renew_collection_claim(
                    self.spec_id, self.until, renewed, self.definition
                )
            except OperationalError as err:
                if delay is None or "locked" not in str(err):
                    raise
                time.sleep(delay)
        raise AssertionError("unreachable")

    def _renew_until_stopped(self) -> None:
        period = max(1, self.lease_seconds // 3)
        try:
            while not self._stop.wait(period):
                renewed = max(
                    int(timezone.now().timestamp()) + self.lease_seconds,
                    self.until + 1,
                )
                if not self._renew(renewed):
                    self.lost.set()
                    return
                self.until = renewed
        except Exception as err:  # noqa: BLE001
            logger.error(
                "Collection lease renewal failure spec_id=%s category=%s",
                self.spec_id,
                error_category(err),
            )
            self.lost.set()
        finally:
            connection.close()


def run_metric_collection_specs_once(
    *,
    due_only: bool = False,
) -> MetricCollectionSpecRun:
    _subject_mapping_warning_keys.clear()
    now = timezone.now()
    now_ts = int(now.timestamp())

    queryset = MetricCollectionSpec.objects.annotate(
        config_text=Cast("config", TextField())
    ).filter(enabled=True)
    if due_only:
        queryset = queryset.filter(next_run_time__lte=now_ts)

    specs = list(queryset)
    if not specs:
        if due_only:
            return MetricCollectionSpecRun(
                total=0, failed=0, warning=0, ingested=0, skipped=0
            )
        raise ValueError("No matching enabled metric collection specs")

    total = 0
    failed = 0
    warning = 0
    ingested = 0
    skipped = 0
    error_messages: list[str] = []

    for spec in specs:
        definition = {
            field: getattr(spec, field) for field in _COLLECTION_DEFINITION_FIELDS
        }
        expected_schedule = spec.next_run_time
        run_at = timezone.now() if due_only else now
        run_ts = int(run_at.timestamp())
        interval = max(1, int(spec.interval_seconds))
        # Count from the start of the sweep, which is also what the due filter
        # compares: a spec that starts a second later in the sweep would
        # otherwise miss every other sweep. Always move past this claim, so a
        # stale owner can never match the new schedule.
        next_run_time = max(now_ts + interval, run_ts + 1)
        if due_only:
            lease_seconds = _collection_lease_seconds(interval)
            claim_until = run_ts + lease_seconds
            if not _claim_due_collection_spec(
                spec.pk,
                spec.next_run_time,
                run_ts,
                claim_until,
                definition,
            ):
                continue
            # Keep ownership through collection, the sink and the registry.
            try:
                with _CollectionLease(
                    spec.pk, definition, claim_until, lease_seconds
                ) as lease:
                    status, item_ingested, item_skipped, error_msg = (
                        _run_single_metric_collection_spec(spec)
                    )
            except _CollectionOwnershipLost:
                logger.info("Collection superseded spec_id=%s", spec.pk)
                continue
            if lease.lost.is_set():
                logger.info("Collection superseded spec_id=%s", spec.pk)
                continue
            expected_schedule = lease.until
        else:
            # Explicit manual runs keep their policy: no claim, fenced by the
            # observed schedule and definition at completion.
            status, item_ingested, item_skipped, error_msg = (
                _run_single_metric_collection_spec(spec)
            )
        if not _finish_due_collection_spec(
            spec.pk,
            expected_schedule,
            definition=definition,
            last_run_at=run_at,
            last_status=status,
            last_error=error_msg,
            next_run_time=next_run_time,
        ):
            logger.info("Collection superseded spec_id=%s", spec.pk)
            continue
        total += 1
        ingested += item_ingested
        skipped += item_skipped

        if status == StatusLevel.CRITICAL:
            failed += 1
        elif status == StatusLevel.WARNING:
            warning += 1
        if len(error_messages) < 5 and (
            status == StatusLevel.CRITICAL
            or (status == StatusLevel.WARNING and error_msg)
        ):
            error_messages.append(f"{spec.name}: {error_msg}")

    if total == 0:
        return MetricCollectionSpecRun(
            total=0, failed=0, warning=0, ingested=0, skipped=0
        )

    if failed > 0 and (total - failed) == 0:
        heartbeat_status = StatusLevel.CRITICAL
        heartbeat_success = False
    elif failed > 0 or warning > 0:
        heartbeat_status = StatusLevel.WARNING
        heartbeat_success = True
    else:
        heartbeat_status = StatusLevel.OK
        heartbeat_success = True

    record_heartbeat(
        "metric_collectors",
        status=heartbeat_status,
        last_error="; ".join(error_messages),
        details={
            "total": total,
            "failed": failed,
            "warning": warning,
            "ingested": ingested,
            "skipped": skipped,
        },
        success=heartbeat_success,
    )

    return MetricCollectionSpecRun(
        total=total,
        failed=failed,
        warning=warning,
        ingested=ingested,
        skipped=skipped,
    )


def record_heartbeat(
    name: str,
    *,
    status: str,
    last_error: str = "",
    details: dict | None = None,
    success: bool = False,
    min_update_interval_seconds: int = 0,
    observed_at: datetime | None = None,
) -> PipelineHeartbeat:
    """Publish the state of one pipeline.

    ``observed_at`` is for callers that publish some time after the event itself:
    an observation older than the published one then no longer replaces it.
    """
    state = (status, last_error, success)
    alias = router.db_for_write(PipelineHeartbeat)
    outer_transaction = connections[alias].in_atomic_block
    marker = object()
    with _heartbeat_write_lock:
        previous = _heartbeat_write_cache.get(name)
        pending, _ = _heartbeat_inflight.get(name, (0, None))
        if (
            not outer_transaction
            and previous is not None
            and _superseded(observed_at, previous[2])
            and (previous[0][2] or not success)
        ):
            # Compared here too: a repeat that was throttled below is newer than
            # the stored row. Only a success after a newer failure has something
            # left to publish, its ``last_success``.
            return PipelineHeartbeat(
                name=name, status=status, last_error=last_error, details=details or {}
            )
        if (
            not outer_transaction
            and not pending
            and min_update_interval_seconds > 0
            and previous is not None
            and previous[0] == state
            and time.monotonic() - previous[1] < min_update_interval_seconds
        ):
            _heartbeat_write_cache[name] = (
                state,
                previous[1],
                observed_at or timezone.now(),
            )
            return PipelineHeartbeat(
                name=name, status=status, last_error=last_error, details=details or {}
            )
        _heartbeat_write_cache.pop(name, None)
        _heartbeat_inflight[name] = (pending + 1, None if pending else marker)

    published = False
    try:
        heartbeat = _write_heartbeat(
            name,
            status=status,
            last_error=last_error,
            details=details,
            success=success,
            observed_at=observed_at,
        )
        # A superseded observation leaves the newer state in place.
        published = (heartbeat.status, heartbeat.last_error) == (status, last_error)
        if outer_transaction:
            # A delayed outer commit must not install stale cached state.
            transaction.on_commit(
                lambda: _heartbeat_write_cache.pop(name, None), using=alias
            )
        return heartbeat
    finally:
        with _heartbeat_write_lock:
            pending, latest = _heartbeat_inflight[name]
            if pending == 1:
                del _heartbeat_inflight[name]
                # Cache only an autocommit publication that never overlapped.
                # Completion order cannot establish database commit order.
                if published and not outer_transaction and latest is marker:
                    _heartbeat_write_cache[name] = (
                        state,
                        time.monotonic(),
                        heartbeat.updated_at,
                    )
            else:
                _heartbeat_inflight[name] = (pending - 1, latest)


def _superseded(observed_at: datetime | None, published_at: datetime | None) -> bool:
    # A published time in the future comes from a clock that was set back since;
    # it must not block every update until the clock has caught up.
    return (
        observed_at is not None
        and published_at is not None
        and observed_at < published_at <= timezone.now()
    )


def _is_heartbeat_sqlite_busy(error: OperationalError) -> bool:
    code = getattr(error.__cause__, "sqlite_errorcode", None)
    if isinstance(code, int):
        return (code & 0xFF) == sqlite3.SQLITE_BUSY
    return str(error).lower() == "database is locked"


def _write_heartbeat(
    name: str,
    *,
    status: str,
    last_error: str,
    details: dict | None,
    success: bool,
    observed_at: datetime | None = None,
) -> PipelineHeartbeat:
    write_connection = connections[router.db_for_write(PipelineHeartbeat)]
    retry_on_busy = (
        write_connection.vendor == "sqlite"
        and not write_connection.in_atomic_block
        and (write_connection.connection is None or write_connection.get_autocommit())
    )
    defaults: dict = {
        "status": status,
        "last_error": last_error,
        "details": details or {},
    }
    if success:
        defaults["last_success"] = observed_at or timezone.now()

    for attempt in range(1, 4):
        try:
            if observed_at is not None:
                return _write_observed_heartbeat(name, defaults, observed_at)
            heartbeat, _ = PipelineHeartbeat.objects.update_or_create(
                name=name, defaults=defaults
            )
            return heartbeat
        except OperationalError as err:
            # Only a standalone write can discard its failed snapshot.
            if not retry_on_busy or attempt == 3 or not _is_heartbeat_sqlite_busy(err):
                raise
            # Small bounded backoff to ride through short write locks.
            time.sleep(0.05 * attempt)

    raise RuntimeError("unreachable")


def _write_observed_heartbeat(
    name: str, defaults: dict, observed_at: datetime
) -> PipelineHeartbeat:
    """Publish an observation unless a newer one is stored (like the Rust agent)."""
    with transaction.atomic(using=router.db_for_write(PipelineHeartbeat)):
        heartbeat, created = (
            PipelineHeartbeat.objects.select_for_update().get_or_create(
                name=name, defaults=defaults
            )
        )
        if not created and _superseded(observed_at, heartbeat.updated_at):
            # A late success still proves that this earlier write worked.
            changes: dict = {}
            if "last_success" in defaults and (
                heartbeat.last_success is None or heartbeat.last_success < observed_at
            ):
                changes = {"last_success": observed_at}
        else:
            # ``save()`` would replace ``updated_at`` with the time of this call.
            changes = {**defaults, "updated_at": observed_at}
        if changes:
            PipelineHeartbeat.objects.filter(pk=heartbeat.pk).update(**changes)
            for field, value in changes.items():
                setattr(heartbeat, field, value)
        return heartbeat


TOKEN_HOST_USAGE_UPDATE_INTERVAL = timedelta(hours=1)
MAX_TOKEN_HOST_USAGE_ROWS = 500
MAX_TOKEN_HOST_USAGE_ID_LENGTH = 128  # IngestTokenHostUsage.host_id


def record_token_host_usage(token: IngestToken, identifiers: set[str]) -> None:
    """Remember which host identifiers ``token`` wrote metrics for.

    Bounded on purpose: ``last_seen_at`` moves at most once per interval, and a
    token keeps at most ``MAX_TOKEN_HOST_USAGE_ROWS`` identifiers, so a token
    holder cannot grow this table without limit.
    """
    now = timezone.now()
    host_ids = {
        canonical
        for canonical in (canonical_host_identifier(item) for item in identifiers)
        if canonical and len(canonical) <= MAX_TOKEN_HOST_USAGE_ID_LENGTH
    }
    if not host_ids:
        return

    known = {
        usage.host_id: usage
        for usage in IngestTokenHostUsage.objects.filter(
            token=token, host_id__in=host_ids
        )
    }
    stale_ids = [
        usage.pk
        for usage in known.values()
        if now - usage.last_seen_at >= TOKEN_HOST_USAGE_UPDATE_INTERVAL
    ]
    if stale_ids:
        IngestTokenHostUsage.objects.filter(
            pk__in=stale_ids,
            last_seen_at__lte=now - TOKEN_HOST_USAGE_UPDATE_INTERVAL,
        ).update(last_seen_at=now)

    new_ids = sorted(host_ids - known.keys())
    if not new_ids:
        return
    with transaction.atomic():
        if connection.features.has_select_for_update:
            # Serialize writers of one token where the database can.
            IngestToken.objects.select_for_update().filter(pk=token.pk).first()
        # Insert first, then trim: on SQLite the insert takes the write lock, so
        # the count below sees every row committed by a concurrent request and
        # the cap holds without row locks.
        IngestTokenHostUsage.objects.bulk_create(
            [
                IngestTokenHostUsage(
                    token=token, host_id=host_id, first_seen_at=now, last_seen_at=now
                )
                for host_id in new_ids
            ],
            ignore_conflicts=True,
        )
        surplus_ids = list(
            IngestTokenHostUsage.objects.filter(token=token)
            .order_by("pk")
            .values_list("pk", flat=True)[MAX_TOKEN_HOST_USAGE_ROWS:]
        )
        if surplus_ids:
            IngestTokenHostUsage.objects.filter(pk__in=surplus_ids).delete()
            logger.warning(
                "Ingest token host usage is full: token_id=%s limit=%s dropped=%s",
                token.pk,
                MAX_TOKEN_HOST_USAGE_ROWS,
                len(surplus_ids),
            )


# Registry ``last_seen_at`` is informational (admin, index page). Moving it at
# most once per interval keeps steady ingest free of SQLite writes.
REGISTRY_LAST_SEEN_UPDATE_INTERVAL = timedelta(seconds=60)


@dataclass
class _RegistryBatch:
    """Distinct registry rows named by one batch of points, in first-seen order."""

    # (subject_type, subject_id) -> last non-empty source_system in the batch.
    subjects: dict[tuple[str, str], str | None]
    # Host subject id -> index of the first point that registers it.
    host_ids: dict[str, int]
    # service_id -> host_id -> latest point index, in last-seen order.
    # Each point supplies its own host subject or its collector host.
    service_hosts: dict[str, dict[str | None, int]]


@dataclass
class _RegistryRows:
    subjects: dict[tuple[str, str], SubjectRegistry]
    hosts: dict[str, HostRegistry]
    services: dict[str, ServiceRegistry]
    # Hosts that existed before this batch created any.
    preexisting_hosts: set[str]


def _collect_registry_batch(points: list[influx.MetricPoint]) -> _RegistryBatch:
    batch = _RegistryBatch(subjects={}, host_ids={}, service_hosts={})
    for index, point in enumerate(points):
        normalized = influx.normalize_metric_point(point)
        key = (normalized.subject_type, normalized.subject_id)
        previous = batch.subjects.get(key)
        batch.subjects[key] = normalized.source_system or previous
        is_host = normalized.subject_type == SubjectType.HOST
        if is_host:
            batch.host_ids.setdefault(normalized.subject_id, index)
        if normalized.service:
            host_id = normalized.subject_id if is_host else normalized.collector_host
            candidates = batch.service_hosts.setdefault(normalized.service, {})
            candidates.pop(host_id, None)
            candidates[host_id] = index
    return batch


def _load_registry_subjects(
    subjects: Collection[tuple[str, str]],
) -> dict[tuple[str, str], SubjectRegistry]:
    if not subjects:
        return {}

    rows = SubjectRegistry.objects.all()
    database = rows.db
    param_limit = connections[database].features.max_query_params or 1000
    # Reserve one bind parameter for each possible type in a chunk.
    type_count = len({subject_type for subject_type, _ in subjects})
    result = {}
    for pairs in batched(subjects, max(min(param_limit, 1000) - type_count, 1)):
        ids_by_type: dict[str, list[str]] = {}
        for subject_type, subject_id in pairs:
            ids_by_type.setdefault(subject_type, []).append(subject_id)
        predicate = Q()
        for subject_type, ids in ids_by_type.items():
            predicate |= Q(subject_type=subject_type, subject_id__in=ids)
        for row in rows.using(database).filter(predicate):
            result[(row.subject_type, row.subject_id)] = row
    return result


def _load_registry_rows(batch: _RegistryBatch) -> _RegistryRows:
    host_ids = set(batch.host_ids) | {
        host_id
        for candidates in batch.service_hosts.values()
        for host_id in candidates
        if host_id
    }
    hosts = {
        row.host_id: row for row in HostRegistry.objects.filter(host_id__in=host_ids)
    }
    return _RegistryRows(
        subjects=_load_registry_subjects(batch.subjects.keys()),
        hosts=hosts,
        services={
            row.service_id: row
            for row in ServiceRegistry.objects.filter(
                service_id__in=batch.service_hosts
            )
        },
        preexisting_hosts=set(hosts),
    )


def _service_target_host(
    service_id: str, batch: _RegistryBatch, rows: _RegistryRows
) -> HostRegistry | None:
    """Return the host the service belongs to after the batch, if any.

    Matches per-point processing: the last point whose host was registered at
    that point (before the batch, or by an earlier or the same point) wins.
    A candidate eligible on an earlier occurrence is still eligible at its last.
    """
    for host_id, index in reversed(batch.service_hosts[service_id].items()):
        if not host_id or host_id not in rows.hosts:
            continue
        if (
            host_id in rows.preexisting_hosts
            or batch.host_ids.get(host_id, index + 1) <= index
        ):
            return rows.hosts[host_id]
    return None


def _last_seen_is_stale(value: datetime | None, now: datetime) -> bool:
    return value is None or now - value >= REGISTRY_LAST_SEEN_UPDATE_INTERVAL


@dataclass
class _RegistryPlan:
    """Row updates by primary key; each write also moves ``last_seen_at``."""

    subject_seen: list[int]
    subject_source: dict[int, str]
    host_seen: list[int]
    service_seen: list[int]
    service_reparent: dict[int, int]

    def is_empty(self) -> bool:
        return not (
            self.subject_seen
            or self.subject_source
            or self.host_seen
            or self.service_seen
            or self.service_reparent
        )


def _plan_registry_updates(
    batch: _RegistryBatch, rows: _RegistryRows, now: datetime
) -> _RegistryPlan:
    """Plan updates for rows that exist; missing rows are created separately."""
    plan = _RegistryPlan(
        subject_seen=[],
        subject_source={},
        host_seen=[],
        service_seen=[],
        service_reparent={},
    )
    for key, source_system in batch.subjects.items():
        subject = rows.subjects.get(key)
        if subject is None:
            continue
        if source_system and subject.source_system != source_system:
            plan.subject_source[subject.pk] = source_system
        elif _last_seen_is_stale(subject.last_seen_at, now):
            plan.subject_seen.append(subject.pk)
    for host_id in batch.host_ids:
        host = rows.hosts.get(host_id)
        if host is not None and _last_seen_is_stale(host.last_seen_at, now):
            plan.host_seen.append(host.pk)
    for service_id in batch.service_hosts:
        service = rows.services.get(service_id)
        if service is None:
            continue
        target = _service_target_host(service_id, batch, rows)
        if target is not None and service.host_id != target.pk:
            plan.service_reparent[service.pk] = target.pk
        elif _last_seen_is_stale(service.last_seen_at, now):
            plan.service_seen.append(service.pk)
    return plan


def _registry_needs_write(
    batch: _RegistryBatch, rows: _RegistryRows, now: datetime
) -> bool:
    if (
        len(rows.subjects) < len(batch.subjects)
        or any(host_id not in rows.hosts for host_id in batch.host_ids)
        or len(rows.services) < len(batch.service_hosts)
    ):
        return True
    return not _plan_registry_updates(batch, rows, now).is_empty()


def _create_missing_registry_rows(
    batch: _RegistryBatch, rows: _RegistryRows, now: datetime
) -> None:
    # get_or_create keeps a concurrent insert of the same row harmless; a row
    # found that way is refreshed by the update plan like any existing row.
    for (subject_type, subject_id), source_system in batch.subjects.items():
        if (subject_type, subject_id) in rows.subjects:
            continue
        subject, _ = SubjectRegistry.objects.get_or_create(
            subject_type=subject_type,
            subject_id=subject_id,
            defaults={
                "display_name": subject_id,
                "source_system": source_system,
                "last_seen_at": now,
            },
        )
        rows.subjects[(subject_type, subject_id)] = subject
    for host_id in batch.host_ids:
        if host_id in rows.hosts:
            continue
        host, _ = HostRegistry.objects.get_or_create(
            host_id=host_id,
            defaults={"display_name": host_id, "last_seen_at": now},
        )
        rows.hosts[host_id] = host
    for service_id in batch.service_hosts:
        if service_id in rows.services:
            continue
        service, _ = ServiceRegistry.objects.get_or_create(
            service_id=service_id,
            defaults={
                "display_name": service_id,
                "host": _service_target_host(service_id, batch, rows),
                "last_seen_at": now,
            },
        )
        rows.services[service_id] = service


def touch_registry_from_points(
    points: list[influx.MetricPoint], *, bound_subject_id: str | None = None
) -> None:
    """Create and refresh subject, host and service registry rows for ``points``.

    Works on the distinct rows of the batch, not per point. Reads run without
    the write lock. Creates and updates share one transaction and only happen
    when a row is missing, changes, or its ``last_seen_at`` is older than
    ``REGISTRY_LAST_SEEN_UPDATE_INTERVAL``.

    With ``bound_subject_id`` every service write is conditional: it never
    re-parents or touches a service that another host owns, even if ownership
    changed after request validation.
    """
    if not points:
        return
    batch = _collect_registry_batch(points)
    now = timezone.now()
    if not _registry_needs_write(batch, _load_registry_rows(batch), now):
        return

    with transaction.atomic():
        # Reload under the write lock so the plan sees committed concurrent work.
        rows = _load_registry_rows(batch)
        _create_missing_registry_rows(batch, rows, now)
        plan = _plan_registry_updates(batch, rows, now)

        if plan.subject_seen:
            SubjectRegistry.objects.filter(
                Q(last_seen_at__isnull=True)
                | Q(last_seen_at__lte=now - REGISTRY_LAST_SEEN_UPDATE_INTERVAL),
                pk__in=plan.subject_seen,
            ).update(last_seen_at=now)
        for pk, source_system in plan.subject_source.items():
            SubjectRegistry.objects.filter(
                Q(last_seen_at__isnull=True) | Q(last_seen_at__lt=now), pk=pk
            ).update(source_system=source_system, last_seen_at=now)
        if plan.host_seen:
            HostRegistry.objects.filter(
                Q(last_seen_at__isnull=True)
                | Q(last_seen_at__lte=now - REGISTRY_LAST_SEEN_UPDATE_INTERVAL),
                pk__in=plan.host_seen,
            ).update(last_seen_at=now)

        writable_services = ServiceRegistry.objects.all()
        if bound_subject_id is not None:
            # Filter inside each UPDATE: never touch a foreign service.
            writable_services = writable_services.filter(
                Q(host__isnull=True) | Q(host__host_id=bound_subject_id)
            )
        if plan.service_seen:
            writable_services.filter(
                Q(last_seen_at__isnull=True)
                | Q(last_seen_at__lte=now - REGISTRY_LAST_SEEN_UPDATE_INTERVAL),
                pk__in=plan.service_seen,
            ).update(last_seen_at=now)
        for pk, host_pk in plan.service_reparent.items():
            writable_services.filter(
                Q(last_seen_at__isnull=True) | Q(last_seen_at__lt=now), pk=pk
            ).update(host_id=host_pk, last_seen_at=now)
