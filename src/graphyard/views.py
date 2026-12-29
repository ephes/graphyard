from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
import logging

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.core.exceptions import RequestDataTooBig
from django.db import connection
from django.db import DatabaseError, OperationalError, transaction
from django.db.models import Case, Count, F, IntegerField, Q, Value, When
from django.http import HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, render
from django.utils.cache import add_never_cache_headers
from django.utils import timezone
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_GET, require_POST

from .auth import (
    authenticate_ingest_token,
    extract_bearer_token,
    record_ingest_token_metadata,
)
from .database import read_snapshot
from .health_auto_export import HEARTBEAT_NAME as HEALTH_EXPORT_HEARTBEAT
from .influx import InfluxConfigurationError, MetricPoint, check_health as influx_health
from .influx import (
    has_control_characters,
    normalize_metric_point,
    parse_finite_float,
    write_points,
)
from .models import (
    ConditionDefinition,
    HostRegistry,
    IngestToken,
    MetricCollectionSpec,
    PipelineHeartbeat,
    ServiceRegistry,
    StatusLevel,
    SubjectRegistry,
)
from .services import (
    record_heartbeat,
    record_token_host_usage,
    touch_registry_from_points,
)
from .token_scope import admit_host_scope, canonical_host_identifier

logger = logging.getLogger(__name__)


class MetricsPayloadValidationError(ValueError):
    def __init__(
        self,
        message: str,
        *,
        parse_rejected: int = 0,
        normalization_rejected: int = 0,
        total_metrics: int = 0,
    ) -> None:
        super().__init__(message)
        self.parse_rejected = parse_rejected
        self.normalization_rejected = normalization_rejected
        self.total_metrics = total_metrics


def _json_error(message: str, *, status: int) -> JsonResponse:
    return JsonResponse({"error": message}, status=status)


def _record_heartbeat_safe(
    name: str,
    *,
    status: str,
    last_error: str = "",
    details: dict | None = None,
    success: bool = False,
    min_update_interval_seconds: int = 0,
    observed_at: datetime | None = None,
) -> None:
    try:
        record_heartbeat(
            name,
            status=status,
            last_error=last_error,
            details=details,
            success=success,
            min_update_interval_seconds=min_update_interval_seconds,
            observed_at=observed_at,
        )
    except OperationalError as err:
        if "database is locked" not in str(err).lower():
            raise
        logger.exception(
            "Failed to persist heartbeat due to SQLite lock: name=%s status=%s",
            name,
            status,
        )


def _reject_binding(
    token: IngestToken,
    message: str,
    *,
    total_metrics: int = 0,
    index: int | None = None,
) -> JsonResponse:
    logger.warning(
        "metrics_ingest_rejected category=binding rejected_requests=1 rejected_count=1 total_metrics=%s token_id=%s index=%s",
        total_metrics,
        token.pk,
        index,
    )
    # Health is public: do not persist the token name or subject/service identities.
    _record_heartbeat_safe(
        "metric_ingest",
        status=StatusLevel.WARNING,
        last_error="Metrics rejected: token subject/host binding",
        details={
            "category": "binding",
            "rejected_count": 1,
            "total_metrics": total_metrics,
        },
    )
    return _json_error(message, status=403)


def _ingest_now() -> datetime:
    return timezone.now()


def _parse_timestamp(value: str) -> datetime:
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    try:
        parsed = parsed.astimezone(UTC)
    except OverflowError:
        raise ValueError("timestamp outside ingest window") from None
    now = _ingest_now()
    if not (
        now - timedelta(seconds=settings.GRAPHYARD_INGEST_MAX_AGE_SECONDS)
        <= parsed
        <= now + timedelta(seconds=settings.GRAPHYARD_INGEST_MAX_FUTURE_SECONDS)
    ):
        raise ValueError("timestamp outside ingest window")
    return parsed


def _unique_metrics_object(pairs):
    result = {}
    for position, (key, value) in enumerate(pairs, start=1):
        if key in result:
            raise MetricsPayloadValidationError(
                f"Duplicate JSON object key at member {position}", parse_rejected=1
            )
        result[key] = value
    return result


def _load_metrics_json(text: str, *, total_metrics: int = 0) -> object:
    try:
        return json.loads(text, object_pairs_hook=_unique_metrics_object)
    except json.JSONDecodeError:
        raise
    except MetricsPayloadValidationError as err:
        err.total_metrics = total_metrics
        raise
    except ValueError:
        raise MetricsPayloadValidationError(
            "JSON integer exceeds the decoder limit",
            parse_rejected=1,
            total_metrics=total_metrics,
        ) from None
    except RecursionError:
        # No exception chaining: the traceback is as deep as the payload.
        raise MetricsPayloadValidationError(
            "JSON payload is nested too deeply",
            parse_rejected=1,
            total_metrics=total_metrics,
        ) from None


def _decode_metrics_ingest_body(body: bytes) -> object:
    # Every malformed body becomes the same bounded validation error with a
    # fixed message, so no decoder exception text reaches responses or the
    # persisted heartbeat.
    try:
        decoded = body.decode("utf-8")
    except UnicodeDecodeError as decode_err:
        raise MetricsPayloadValidationError(
            "Payload is not valid UTF-8",
            parse_rejected=1,
            total_metrics=0,
        ) from decode_err
    try:
        payload = _load_metrics_json(decoded)
        if (
            isinstance(payload, dict)
            and "metric" in payload
            and "metrics" not in payload
        ):
            # A newline-delimited batch that holds a single metric.
            return [payload]
        return payload
    except (json.JSONDecodeError, MetricsPayloadValidationError) as json_err:
        # Vector batched payloads may be sent as newline-delimited JSON objects.
        lines = [line.strip() for line in decoded.splitlines() if line.strip()]
        if len(lines) < 2:
            if isinstance(json_err, MetricsPayloadValidationError):
                raise
            raise MetricsPayloadValidationError(
                "Invalid JSON payload",
                parse_rejected=1,
                total_metrics=0,
            ) from json_err

        parsed_lines: list[object] = []
        for line in lines:
            try:
                parsed_lines.append(_load_metrics_json(line, total_metrics=len(lines)))
            except json.JSONDecodeError as ndjson_err:
                raise MetricsPayloadValidationError(
                    "Invalid JSON payload",
                    parse_rejected=1,
                    total_metrics=len(lines),
                ) from ndjson_err
        return parsed_lines


def _is_reserved_influx_tag_key(key: str) -> bool:
    """Tag keys InfluxDB reserves for itself or cannot store."""
    return not key or key == "time" or key.startswith("_")


def _parse_metrics_payload(payload: object) -> list[MetricPoint]:
    if isinstance(payload, dict):
        payload = payload.get("metrics")

    if not isinstance(payload, list):
        raise MetricsPayloadValidationError(
            "Body must be a JSON list or object with a metrics list",
            parse_rejected=1,
        )

    points: list[MetricPoint] = []
    payload_size = len(payload)
    identity_limits = {
        "subject_id": SubjectRegistry._meta.get_field("subject_id").max_length,
        "host": HostRegistry._meta.get_field("host_id").max_length,
        "service": ServiceRegistry._meta.get_field("service_id").max_length,
        "source_system": SubjectRegistry._meta.get_field("source_system").max_length,
    }

    def _parse_error(message: str) -> MetricsPayloadValidationError:
        return MetricsPayloadValidationError(
            message,
            parse_rejected=1,
            total_metrics=payload_size,
        )

    def _normalization_error(message: str) -> MetricsPayloadValidationError:
        return MetricsPayloadValidationError(
            message,
            normalization_rejected=1,
            total_metrics=payload_size,
        )

    for idx, item in enumerate(payload):
        if not isinstance(item, dict):
            raise _parse_error(f"Metric at index {idx} must be an object")

        ts_raw = item.get("ts")
        host = item.get("host")
        metric = item.get("metric")
        value = item.get("value")

        if not isinstance(ts_raw, str):
            raise _parse_error(f"Metric at index {idx} has invalid ts")
        if host is not None and not isinstance(host, str):
            raise _parse_error(f"Metric at index {idx} has invalid host")
        if not isinstance(metric, str) or not metric:
            raise _parse_error(f"Metric at index {idx} has invalid metric")

        if value is None:
            raise _parse_error(f"Metric at index {idx} has invalid value")
        try:
            parsed_value = parse_finite_float(value)
        except (TypeError, ValueError) as err:
            raise _parse_error(
                f"Metric at index {idx} has invalid value (must be a finite number)"
            ) from err

        service = item.get("service")
        if service is not None and not isinstance(service, str):
            raise _parse_error(f"Metric at index {idx} has invalid service")

        raw_tags = item.get("tags")
        if raw_tags is None:
            tags: dict[str, str] = {}
        elif isinstance(raw_tags, dict):
            if len(raw_tags) > 32:
                raise _parse_error(f"Metric at index {idx} exceeds 32 tags")
            tags = {str(key): str(tag_value) for key, tag_value in raw_tags.items()}
        else:
            raise _parse_error(f"Metric at index {idx} has invalid tags")

        for name in (
            "metric",
            "host",
            "service",
            "subject_type",
            "subject_id",
            "source_system",
            "source_instance",
            "source_entity_id",
            "collector_service",
            "collector_host",
        ):
            dimension = item.get(name)
            limit = identity_limits.get(name, 256)
            if isinstance(dimension, str) and len(dimension) > limit:
                raise _parse_error(
                    f"Metric at index {idx} has overlong {name} (max {limit} characters)"
                )
            if isinstance(dimension, str) and has_control_characters(dimension):
                reason = "metric identity contains unsupported control characters"
                logger.warning(
                    "Rejected metric payload at index=%s metric=%r: %r",
                    idx,
                    metric[:256],
                    reason,
                )
                raise _normalization_error(
                    f"Metric at index {idx} failed validation: {reason}"
                )
        if any(len(key) > 256 or len(value) > 256 for key, value in tags.items()):
            raise _parse_error(f"Metric at index {idx} has overlong tag key or value")
        if any(_is_reserved_influx_tag_key(key) for key in tags):
            # InfluxDB owns `time` and `_` keys: one such point could fail the
            # whole batch write (heartbeat CRITICAL, HTTP 503). The client
            # library silently drops an empty key, losing that tag.
            raise _parse_error(
                f"Metric at index {idx} has a reserved tag key "
                "(empty, 'time' or starting with '_')"
            )

        host_raw = host.strip() if isinstance(host, str) else ""
        service_raw = service.strip() if isinstance(service, str) else ""

        subject_type = item.get("subject_type")
        if subject_type is None:
            if host_raw:
                subject_type = "host"
            else:
                raise _parse_error(
                    f"Metric at index {idx} missing subject_type and legacy host fallback"
                )
        if not isinstance(subject_type, str):
            raise _parse_error(f"Metric at index {idx} has invalid subject_type")

        subject_id = item.get("subject_id")
        if subject_id is None:
            if host_raw:
                subject_id = host_raw
            else:
                raise _parse_error(
                    f"Metric at index {idx} missing subject_id and legacy host fallback"
                )
        if not isinstance(subject_id, str):
            raise _parse_error(f"Metric at index {idx} has invalid subject_id")

        source_system = item.get("source_system")
        if source_system is None:
            source_system = service_raw or "legacy"
        if not isinstance(source_system, str):
            raise _parse_error(f"Metric at index {idx} has invalid source_system")

        source_instance = item.get("source_instance", "default")
        if source_instance is None:
            source_instance = "default"
        if not isinstance(source_instance, str):
            raise _parse_error(f"Metric at index {idx} has invalid source_instance")

        source_entity_id = item.get("source_entity_id")
        if source_entity_id is not None and not isinstance(source_entity_id, str):
            raise _parse_error(f"Metric at index {idx} has invalid source_entity_id")

        collector_service = item.get("collector_service")
        if collector_service is None:
            collector_service = service_raw or "graphyard-ingest"
        if not isinstance(collector_service, str):
            raise _parse_error(f"Metric at index {idx} has invalid collector_service")

        collector_host = item.get("collector_host")
        if collector_host is None:
            collector_host = host_raw or str(subject_id)
        if not isinstance(collector_host, str):
            raise _parse_error(f"Metric at index {idx} has invalid collector_host")

        try:
            normalized = normalize_metric_point(
                MetricPoint(
                    ts=_parse_timestamp(ts_raw),
                    metric=metric,
                    value=parsed_value,
                    subject_type=subject_type,
                    subject_id=subject_id,
                    source_system=source_system,
                    source_instance=source_instance,
                    source_entity_id=source_entity_id,
                    collector_service=collector_service,
                    collector_host=collector_host,
                    host=host_raw or None,
                    service=service_raw or None,
                    tags=tags,
                )
            )
        except ValueError as err:
            logger.warning(
                "Rejected metric payload at index=%s metric=%r: %r",
                idx,
                metric[:256],
                str(err)[:512],
            )
            raise _normalization_error(
                f"Metric at index {idx} failed validation: {err}"
            ) from err

        # Validate the values actually persisted, including legacy fallbacks and
        # Unicode normalization that can expand a subject identifier.
        for name, limit in identity_limits.items():
            dimension = getattr(normalized, name)
            if dimension is not None and len(dimension) > limit:
                raise _normalization_error(
                    f"Metric at index {idx} has overlong {name} (max {limit} characters)"
                )

        points.append(normalized)

    return points


def _point_host_identifiers(point: MetricPoint) -> tuple[str, ...]:
    # Every identifier a point claims to speak for. ``host`` is either absent or
    # equal to ``subject_id`` after normalization.
    return (point.subject_id, point.collector_host)


def _first_out_of_scope_index(
    token: IngestToken, points: list[MetricPoint]
) -> int | None:
    scope = admit_host_scope(token.host_scope)
    if scope.unrestricted:
        return None
    for idx, point in enumerate(points):
        for identifier in _point_host_identifiers(point):
            if not scope.allows(identifier):
                return idx
    return None


def _serialize_condition(
    condition: ConditionDefinition, *, detailed: bool
) -> dict[str, object]:
    payload: dict[str, object] = {
        "id": condition.id,
        "name": condition.name,
        "status": condition.status,
        "last_evaluated": (
            condition.last_evaluated.isoformat() if condition.last_evaluated else None
        ),
    }
    if detailed:
        payload["message"] = condition.message
    return payload


def _summarize_conditions(conditions: list[ConditionDefinition]) -> dict[str, int]:
    summary = {
        "total": len(conditions),
        StatusLevel.OK: 0,
        StatusLevel.WARNING: 0,
        StatusLevel.CRITICAL: 0,
    }
    for condition in conditions:
        if condition.status in summary:
            summary[condition.status] += 1
    return summary


def _reject_explicit_binding(token, payload):
    if token.bound_subject_id:
        # Check explicit identities before normalization can discard a legacy
        # host or reject inconsistent host/subject claims with a generic 400.
        items = payload.get("metrics") if isinstance(payload, dict) else payload
        if isinstance(items, list):
            for idx, item in enumerate(items):
                if not isinstance(item, dict):
                    continue  # Ordinary payload validation reports malformed points.
                for field in ("host", "subject_id", "collector_host"):
                    value = item.get(field)
                    if field == "host" and isinstance(value, str) and not value.strip():
                        continue  # Legacy blank host is absent when canonical fields exist.
                    if (
                        isinstance(value, str)
                        and canonical_host_identifier(value) != token.bound_subject_id
                    ):
                        return _reject_binding(
                            token,
                            f"Metric at index {idx} is outside this token subject/host binding",
                            total_metrics=len(items),
                            index=idx,
                        )

    return None


def _authorize_metric_points(token, payload, points):
    """Validate the current token after acquiring its write-admission lock."""
    if not token.bound_subject_id and settings.GRAPHYARD_REQUIRE_BOUND_INGEST_TOKENS:
        return _reject_binding(
            token, "This ingest token requires a subject/host binding"
        )

    rejected = _reject_explicit_binding(token, payload)
    if rejected is not None:
        return rejected

    if token.bound_subject_id:
        binding = token.bound_subject_id
        # Validate actual persisted identities too, including inferred fallbacks.
        for idx, point in enumerate(points):
            identifiers = _point_host_identifiers(point)
            if not binding or any(
                canonical_host_identifier(value) != binding for value in identifiers
            ):
                return _reject_binding(
                    token,
                    f"Metric at index {idx} is outside this token subject/host binding",
                    total_metrics=len(points),
                    index=idx,
                )
        service_ids = {point.service for point in points if point.service}
        foreign_services = set(
            ServiceRegistry.objects.filter(
                service_id__in=service_ids, host__isnull=False
            )
            .exclude(host__host_id=binding)
            .values_list("service_id", flat=True)
        )
        for idx, point in enumerate(points):
            if point.service in foreign_services:
                return _reject_binding(
                    token,
                    f"Metric at index {idx} names a service that belongs to another host",
                    total_metrics=len(points),
                    index=idx,
                )

    out_of_scope_index = _first_out_of_scope_index(token, points)
    if out_of_scope_index is not None:
        # All or nothing, like payload validation: nothing is written, no
        # registry row is touched.
        logger.warning(
            "metrics_ingest_rejected category=scope rejected_requests=1 rejected_count=1 total_metrics=%s token_id=%s index=%s",
            len(points),
            token.pk,
            out_of_scope_index,
        )
        # Fixed text only: the heartbeat is readable without a credential.
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.WARNING,
            last_error="Metrics rejected: outside the token host scope",
            details={
                "category": "scope",
                "rejected_count": 1,
                "total_metrics": len(points),
            },
        )
        return _json_error(
            f"Metric at index {out_of_scope_index} is outside the host scope of this token",
            status=403,
        )

    return None


@csrf_exempt
@require_POST
def metrics_ingest(request: HttpRequest) -> JsonResponse:
    token = authenticate_ingest_token(request, update_metadata=False)
    if token is None:
        logger.warning(
            "metrics_ingest_rejected category=auth rejected_requests=1 rejected_count=1"
        )
        return _json_error("Missing or invalid bearer token", status=401)

    if not token.bound_subject_id and settings.GRAPHYARD_REQUIRE_BOUND_INGEST_TOKENS:
        return _reject_binding(
            token, "This ingest token requires a subject/host binding"
        )

    status = 400
    try:
        try:
            # Django reads at most DATA_UPLOAD_MAX_MEMORY_SIZE bytes here.
            body = request.body
        except RequestDataTooBig:
            status = 413
            raise MetricsPayloadValidationError(
                "Payload too large", parse_rejected=1, total_metrics=0
            ) from None
        payload = _decode_metrics_ingest_body(body)
    except MetricsPayloadValidationError as err:
        logger.warning(
            "metrics_ingest_rejected category=parse parse_rejected=%s normalization_rejected=0 rejected_count=%s total_metrics=%s reason=%s",
            err.parse_rejected,
            err.parse_rejected,
            err.total_metrics,
            err,
        )
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.WARNING,
            last_error=str(err),
            details={
                "category": "parse",
                "parse_rejected": err.parse_rejected,
                "normalization_rejected": 0,
                "rejected_count": err.parse_rejected,
                "total_metrics": err.total_metrics,
            },
        )
        return _json_error(str(err), status=status)

    rejected = _reject_explicit_binding(token, payload)
    if rejected is not None:
        return rejected

    try:
        points = _parse_metrics_payload(payload)
    except ValueError as err:
        parse_rejected = getattr(err, "parse_rejected", 1)
        normalization_rejected = getattr(err, "normalization_rejected", 0)
        rejected_count = parse_rejected + normalization_rejected
        total_metrics = getattr(err, "total_metrics", 0)
        category = (
            "normalization"
            if normalization_rejected and not parse_rejected
            else "parse"
        )
        logger.warning(
            "metrics_ingest_rejected category=%s parse_rejected=%s normalization_rejected=%s rejected_count=%s total_metrics=%s reason=%s",
            category,
            parse_rejected,
            normalization_rejected,
            rejected_count,
            total_metrics,
            err,
        )
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.WARNING,
            last_error=str(err),
            details={
                "category": category,
                "parse_rejected": parse_rejected,
                "normalization_rejected": normalization_rejected,
                "rejected_count": rejected_count,
                "total_metrics": total_metrics,
            },
        )
        return _json_error(str(err), status=400)

    write_finished_at: datetime | None = None
    try:
        with transaction.atomic():
            # A no-op UPDATE reserves this token until the external write returns.
            # Every revoke/scope/binding/hash writer uses the same database row;
            # SQLite serializes writers even though select_for_update is a no-op.
            IngestToken.objects.filter(pk=token.pk).update(enabled=F("enabled"))
            current = IngestToken.objects.filter(pk=token.pk, enabled=True).first()
            raw_token = extract_bearer_token(request)
            if (
                current is None
                or raw_token is None
                or not current.check_token(raw_token)
            ):
                return _json_error("Missing or invalid bearer token", status=401)
            token = current
            rejected = _authorize_metric_points(token, payload, points)
            if rejected is not None:
                return rejected
            record_ingest_token_metadata(token, raw_token)
            try:
                written = write_points(points)
            finally:
                # Taken under the reservation: the heartbeat is recorded later
                # and must not replace the result of a write that ended after.
                write_finished_at = timezone.now()
    except DatabaseError as err:
        # Do not attempt another DB write while admission/commit is unavailable.
        # The sink may have accepted bytes if commit failed after its return.
        logger.warning(
            "metrics_ingest_rejected category=admission error_type=%s",
            type(err).__name__,
        )
        return _json_error("Metric database unavailable; retry later", status=503)
    except InfluxConfigurationError as err:
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.CRITICAL,
            last_error=str(err),
            details={},
            observed_at=write_finished_at,
        )
        return _json_error("InfluxDB is not configured", status=503)
    except Exception as err:  # noqa: BLE001
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.CRITICAL,
            last_error=str(err),
            details={},
            observed_at=write_finished_at,
        )
        return _json_error("Failed to persist metrics", status=503)

    if not written:
        # Nothing reached InfluxDB (an empty batch, for example), so this
        # request says nothing about whether writes work.
        return JsonResponse({"status": "accepted", "ingested": 0}, status=202)

    bookkeeping_degraded = False
    try:
        if not token.bound_subject_id:
            touch_registry_from_points(points)
        else:
            touch_registry_from_points(points, bound_subject_id=token.bound_subject_id)
    except DatabaseError as err:
        bookkeeping_degraded = True
        logger.warning(
            "metrics_ingest_bookkeeping_degraded stage=registry error_type=%s",
            type(err).__name__,
        )

    try:
        record_token_host_usage(
            token,
            {
                identifier
                for point in points
                for identifier in _point_host_identifiers(point)
            },
        )
    except DatabaseError as err:
        bookkeeping_degraded = True
        logger.warning(
            "metrics_ingest_bookkeeping_degraded stage=token_usage error_type=%s",
            type(err).__name__,
        )

    try:
        _record_heartbeat_safe(
            "metric_ingest",
            status=StatusLevel.WARNING if bookkeeping_degraded else StatusLevel.OK,
            last_error="Metric bookkeeping degraded" if bookkeeping_degraded else "",
            details={
                "ingested": written,
                "token": token.name,
                "bookkeeping_degraded": bookkeeping_degraded,
            },
            success=True,
            min_update_interval_seconds=settings.GRAPHYARD_INGEST_HEARTBEAT_MIN_INTERVAL_SECONDS,
            observed_at=write_finished_at,
        )
    except DatabaseError as err:
        logger.warning(
            "metrics_ingest_bookkeeping_degraded stage=heartbeat error_type=%s",
            type(err).__name__,
        )
    return JsonResponse({"status": "accepted", "ingested": written}, status=202)


@require_GET
def conditions_list(request: HttpRequest) -> JsonResponse:
    detailed = request.user.is_authenticated
    conditions = list(ConditionDefinition.objects.filter(enabled=True).order_by("id"))
    response = JsonResponse(
        {
            "conditions": [
                _serialize_condition(item, detailed=detailed) for item in conditions
            ],
            "summary": _summarize_conditions(conditions),
        }
    )
    if detailed:
        add_never_cache_headers(response)
    return response


@require_GET
def condition_detail(request: HttpRequest, condition_id: int) -> JsonResponse:
    condition = get_object_or_404(ConditionDefinition, id=condition_id, enabled=True)

    detailed = request.user.is_authenticated
    payload = _serialize_condition(condition, detailed=detailed)
    if not detailed:
        return JsonResponse(payload)
    payload["config"] = {
        "metric_name": condition.metric_name,
        "host_filter": condition.host_filter,
        "subject_type_filter": condition.subject_type_filter,
        "subject_id_filter": condition.subject_id_filter,
        "service_filter": condition.service_filter,
        "tags_filter": condition.tags_filter,
        "operator": condition.operator,
        "warning_threshold": condition.warning_threshold,
        "critical_threshold": condition.critical_threshold,
        "window_minutes": condition.window_minutes,
        "breach_minutes": condition.breach_minutes,
        "stale_after_seconds": condition.stale_after_seconds,
        "stale_limit_seconds": condition.stale_limit_seconds(),
        "alert_when_stale": condition.alert_when_stale,
    }
    payload["last_value"] = condition.last_value

    response = JsonResponse(payload)
    add_never_cache_headers(response)
    return response


PIPELINE_NAMES = ("metric_ingest", "metric_collectors", "condition_evaluator")


def _component_status_rank(status: str) -> int:
    if status == StatusLevel.CRITICAL:
        return 3
    if status == StatusLevel.WARNING:
        return 2
    return 1


def _heartbeat_component(
    heartbeat: PipelineHeartbeat | None, now: datetime
) -> dict[str, object]:
    if heartbeat is None:
        return {
            "status": StatusLevel.WARNING,
            "message": "No heartbeat yet",
            "last_success": None,
            "age_seconds": None,
            "details": {},
        }

    if heartbeat.last_success is None:
        return {
            "status": max(
                (heartbeat.status, StatusLevel.WARNING), key=_component_status_rank
            ),
            "message": heartbeat.last_error or "No successful run yet",
            "last_success": None,
            "age_seconds": None,
            "details": heartbeat.details,
        }

    # Allow small clock differences, but never advertise implausible success.
    if heartbeat.last_success > now + timedelta(seconds=60):
        return {
            "status": max(
                (heartbeat.status, StatusLevel.WARNING), key=_component_status_rank
            ),
            "message": (heartbeat.last_error + "; " if heartbeat.last_error else "")
            + "Success timestamp is in the future",
            "last_success": heartbeat.last_success.isoformat(),
            "age_seconds": None,
            "details": heartbeat.details,
        }

    age_seconds = max(0, int((now - heartbeat.last_success).total_seconds()))
    age_status = StatusLevel.OK
    if age_seconds >= settings.HEARTBEAT_CRITICAL_SECONDS:
        age_status = StatusLevel.CRITICAL
    elif age_seconds >= settings.HEARTBEAT_WARNING_SECONDS:
        age_status = StatusLevel.WARNING
    status = max((heartbeat.status, age_status), key=_component_status_rank)

    return {
        "status": status,
        "message": heartbeat.last_error,
        "last_success": heartbeat.last_success.isoformat(),
        "age_seconds": age_seconds,
        "details": heartbeat.details,
    }


MAX_NAMED_COLLECTORS = 5


def _collector_results() -> list[tuple[str, str]]:
    """Name and last status of every enabled collector that has run."""
    return list(
        MetricCollectionSpec.objects.filter(enabled=True, last_run_at__isnull=False)
        .order_by("name")
        .values_list("name", "last_status")
    )


def _with_collector_results(
    component: dict[str, object], results: list[tuple[str, str]]
) -> dict[str, object]:
    """Add the last result of every collector to the heartbeat component.

    The heartbeat covers only the collectors of the latest sweep. One with a
    longer interval would drop out of the status between its runs.
    """
    failing = [name for name, status in results if status != StatusLevel.OK]
    if not failing:
        return component
    all_critical = all(status == StatusLevel.CRITICAL for _, status in results)
    names = ", ".join(failing[:MAX_NAMED_COLLECTORS])
    if len(failing) > MAX_NAMED_COLLECTORS:
        names += ", ..."
    summary = (
        f"{len(failing)} of {len(results)} collectors not ok in their last run: {names}"
    )
    return {
        **component,
        "status": max(
            (
                str(component["status"]),
                StatusLevel.CRITICAL if all_critical else StatusLevel.WARNING,
            ),
            key=_component_status_rank,
        ),
        "message": "; ".join(
            text for text in (str(component["message"]), summary) if text
        ),
    }


def _public_health_components(
    database_component: dict[str, object],
    influx_component: dict[str, object],
    pipelines: dict[str, dict[str, object]],
) -> dict[str, object]:
    """Status-only view of the health components for unauthenticated callers.

    Messages, error texts, heartbeat details and the InfluxDB instance name can
    contain internal hosts, URLs and token names, so they are only returned to
    logged-in users.
    """
    return {
        "database": {"status": database_component["status"]},
        "influxdb": {"status": influx_component["status"]},
        "pipelines": {
            name: {
                "status": component["status"],
                "last_success": component["last_success"],
                "age_seconds": component["age_seconds"],
            }
            for name, component in pipelines.items()
        },
    }


@transaction.non_atomic_requests
@require_GET
def health(request: HttpRequest) -> JsonResponse:
    now = timezone.now()

    database_component: dict[str, object]
    pipeline_names = PIPELINE_NAMES
    # Resolve the lazy session login before the snapshot: on PostgreSQL the
    # snapshot is READ ONLY, and Django may write the session while resolving it
    # (flush on a stale auth hash, key rotation on a fallback secret).
    # A failing session lookup is database evidence too; details are shown only
    # when all of it succeeds.
    detailed = False
    try:
        authenticated = request.user.is_authenticated
        with read_snapshot():
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
            heartbeats = {
                heartbeat.name: heartbeat
                for heartbeat in PipelineHeartbeat.objects.filter(
                    name__in=(*pipeline_names, HEALTH_EXPORT_HEARTBEAT)
                )
            }
            health_export = _heartbeat_component(
                heartbeats.get(HEALTH_EXPORT_HEARTBEAT), now
            )
            pipelines = {
                name: _heartbeat_component(heartbeats.get(name), now)
                for name in pipeline_names
            }
            pipelines["metric_collectors"] = _with_collector_results(
                pipelines["metric_collectors"], _collector_results()
            )
            conditions = ConditionDefinition.objects.filter(enabled=True).aggregate(
                total=Count("pk"),
                **{
                    status: Count("pk", filter=Q(status=status))
                    for status in (
                        StatusLevel.OK,
                        StatusLevel.WARNING,
                        StatusLevel.CRITICAL,
                    )
                },
            )
            database_component = {"status": StatusLevel.OK, "message": "ok"}
        detailed = authenticated
    except DatabaseError:
        database_component = {
            "status": StatusLevel.CRITICAL,
            "message": "Database unavailable",
        }
        # Discard partial evidence and do not perform any more dependent reads.
        pipelines = {
            name: {
                "status": StatusLevel.WARNING,
                "message": "Database unavailable",
                "last_success": None,
                "age_seconds": None,
                "details": {},
            }
            for name in pipeline_names
        }
        health_export = _heartbeat_component(None, now)
        conditions = dict.fromkeys(("total", "ok", "warning", "critical"))

    influx_component: dict[str, object]
    try:
        influx_status = influx_health()
        mapped_status = (
            StatusLevel.OK
            if influx_status.get("status", "").lower() == "pass"
            else StatusLevel.WARNING
        )
        influx_component = {
            "status": mapped_status,
            "message": influx_status.get("message", ""),
            "name": influx_status.get("name", ""),
        }
    except Exception as err:  # noqa: BLE001
        influx_component = {"status": StatusLevel.CRITICAL, "message": str(err)}

    status_values: list[str] = [
        str(database_component["status"]),
        str(influx_component["status"]),
        str(pipelines["metric_ingest"]["status"]),
        str(pipelines["metric_collectors"]["status"]),
        str(pipelines["condition_evaluator"]["status"]),
    ]
    overall = max(status_values, key=_component_status_rank)

    components: dict[str, object] = {
        "database": database_component,
        "influxdb": influx_component,
        "pipelines": pipelines,
    }
    if not detailed:
        components = _public_health_components(
            database_component, influx_component, pipelines
        )
    if settings.GRAPHYARD_HEALTH_EXPORT_TOKEN:
        # Exports have no fixed rhythm, so the age never changes the overall status.
        components["health_export"] = {
            key: health_export[key] for key in ("last_success", "age_seconds")
        }

    return JsonResponse(
        {
            "status": overall,
            "checked_at": now.isoformat(),
            "components": components,
            "conditions": conditions,
        },
        status=503 if database_component["status"] == StatusLevel.CRITICAL else 200,
    )


# The operator page lists at most this many enabled conditions; the most
# severe ones come first, so a truncated list never hides a firing condition
# behind an OK one.
INDEX_CONDITION_LIMIT = 200

_CONDITION_SEVERITY = Case(
    When(status=StatusLevel.CRITICAL, then=Value(0)),
    When(status=StatusLevel.WARNING, then=Value(1)),
    default=Value(2),
    output_field=IntegerField(),
)


def _format_age(seconds: int | None) -> str | None:
    if seconds is None:
        return None
    if seconds < 0:
        return "in the future"
    for unit_seconds, unit in ((86400, "d"), (3600, "h"), (60, "m")):
        if seconds >= unit_seconds:
            return f"{seconds // unit_seconds}{unit} ago"
    return f"{seconds}s ago"


def _condition_row(condition: ConditionDefinition, now: datetime) -> dict[str, object]:
    age_seconds = None
    if condition.last_evaluated is not None:
        age_seconds = int((now - condition.last_evaluated).total_seconds())
    return {"condition": condition, "age": _format_age(age_seconds)}


@never_cache
@login_required
def host_service_index(request: HttpRequest) -> HttpResponse:
    # One read snapshot: hosts, services, conditions and pipeline heartbeats
    # on the page come from the same committed state. login_required has
    # resolved the session before the snapshot starts.
    with read_snapshot():
        hosts = list(
            HostRegistry.objects.filter(enabled=True, services__enabled=True)
            .distinct()
            .order_by("host_id")
        )
        services = list(
            ServiceRegistry.objects.filter(enabled=True).select_related("host")
        )
        enabled_conditions = ConditionDefinition.objects.filter(enabled=True)
        condition_counts = enabled_conditions.aggregate(
            total=Count("pk"),
            critical=Count("pk", filter=Q(status=StatusLevel.CRITICAL)),
            warning=Count("pk", filter=Q(status=StatusLevel.WARNING)),
        )
        conditions = list(
            enabled_conditions.annotate(severity=_CONDITION_SEVERITY).order_by(
                "severity", "name"
            )[:INDEX_CONDITION_LIMIT]
        )
        heartbeats = {
            heartbeat.name: heartbeat
            for heartbeat in PipelineHeartbeat.objects.filter(name__in=PIPELINE_NAMES)
        }
        collector_results = _collector_results()

    # Take the clock after the snapshot: an evaluation committed while the
    # request waited for the snapshot must not look like it is in the future.
    now = timezone.now()
    pipelines = []
    for name in PIPELINE_NAMES:
        component = _heartbeat_component(heartbeats.get(name), now)
        if name == "metric_collectors":
            component = _with_collector_results(component, collector_results)
        age_seconds = component["age_seconds"]
        pipelines.append(
            {
                "name": name,
                "status": component["status"],
                "message": component["message"],
                "age": _format_age(
                    age_seconds if isinstance(age_seconds, int) else None
                ),
            }
        )
    evaluator_status = pipelines[PIPELINE_NAMES.index("condition_evaluator")]["status"]

    context = {
        "hosts": hosts,
        "services": services,
        "grafana_base_url": settings.GRAFANA_BASE_URL,
        "conditions": [_condition_row(condition, now) for condition in conditions],
        "condition_counts": condition_counts,
        "conditions_truncated": condition_counts["total"] > len(conditions),
        "pipelines": pipelines,
        "evaluator_status": evaluator_status,
        "conditions_maybe_stale": evaluator_status
        in (StatusLevel.WARNING, StatusLevel.CRITICAL),
    }
    return render(request, "graphyard/index.html", context)
