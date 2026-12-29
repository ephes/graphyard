from __future__ import annotations

import asyncio
import csv
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import cache
import json
from io import BytesIO, StringIO
import logging
import math
import re
import socket
import ssl
import time
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

from django.conf import settings
import httpx
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.flux_csv_parser import FluxCsvParser, FluxSerializationMode
from influxdb_client.rest import ApiException
from urllib3 import Timeout
from urllib3.exceptions import (
    ConnectTimeoutError,
    LocationParseError,
    NameResolutionError,
    NewConnectionError,
    ProtocolError,
    ReadTimeoutError,
    URLSchemeUnknown,
)
from urllib3.response import HTTPResponse
from urllib3.util import parse_url

from .condition_duration import validate_condition_duration
from .models import SubjectType

if TYPE_CHECKING:
    from .models import ConditionDefinition


class InfluxConfigurationError(RuntimeError):
    pass


class InfluxTransferError(RuntimeError):
    """A response exceeded a transfer budget, after possible submission."""


logger = logging.getLogger(__name__)

# Shared InfluxDB 2.7.12 / 3.12.2 storage domain at writer microsecond precision.
_AUTO_TIMESTAMP_MIN = datetime(1677, 9, 21, 0, 12, 43, 145225, tzinfo=UTC)
_AUTO_TIMESTAMP_MAX = datetime(2262, 4, 11, 23, 39, 59, 999999, tzinfo=UTC)

_SUBJECT_ID_PATTERN = re.compile(r"[a-z0-9]+(?:_[a-z0-9]+)*")
_DIMENSION_VALUE_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.-]*")
_CONTROL_CHARACTERS = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_QUERY_SELECTION_MISMATCH = "InfluxDB query result does not match selection"
_RESERVED_TAG_KEYS = {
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
}


@dataclass(frozen=True)
class MetricPoint:
    ts: datetime
    metric: str
    value: float
    subject_type: str
    subject_id: str
    source_system: str
    collector_service: str
    collector_host: str
    source_instance: str = "default"
    source_entity_id: str | None = None
    host: str | None = None
    service: str | None = None
    tags: dict[str, str] | None = None


class NormalizedMetricPoint(MetricPoint):
    """Checked and folded by ``normalize_metric_point``, which returns it as is."""


@dataclass(frozen=True)
class MetricSample:
    ts: datetime
    value: float
    host: str
    metric: str
    service: str | None
    subject_type: str | None = None
    subject_id: str | None = None
    source_system: str | None = None
    source_instance: str | None = None
    source_entity_id: str | None = None
    collector_service: str | None = None
    collector_host: str | None = None
    tags: dict[str, str] = field(default_factory=dict)


def normalize_subject_id(raw: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", raw.strip().lower())
    normalized = re.sub(r"_+", "_", normalized).strip("_")
    if not normalized or _SUBJECT_ID_PATTERN.fullmatch(normalized) is None:
        raise ValueError(
            f"Invalid subject_id {raw!r}: expected lowercase snake_case identifier"
        )
    return normalized


def _normalize_dimension_value(
    raw: str | None,
    *,
    field_name: str,
    fallback: str | None = None,
) -> str:
    value = (raw or "").strip().lower()
    if not value:
        if fallback is not None:
            value = fallback
        else:
            raise ValueError(f"{field_name} is required")
    value = re.sub(r"\s+", "_", value)
    if _DIMENSION_VALUE_PATTERN.fullmatch(value) is None:
        raise ValueError(
            f"Invalid {field_name} {raw!r}: expected lowercase token with [a-z0-9_.-]"
        )
    return value


def parse_finite_float(raw: object) -> float:
    """Parse a metric value, rejecting NaN and +/-Infinity.

    The InfluxDB client silently drops non-finite fields, so such a point would
    be serialised as an empty line while still being counted as written.
    """
    value = float(str(raw))
    if not math.isfinite(value):
        raise ValueError(f"metric value must be finite, got {raw!r}")
    return value


def _parse_query_value(raw: object) -> float:
    try:
        return parse_finite_float(raw)
    except (TypeError, ValueError, OverflowError) as err:
        raise InfluxConfigurationError(
            "InfluxDB query sample must be a finite number"
        ) from err


def _validate_point_dimensions(item: MetricPoint) -> None:
    for name in (
        "metric",
        "subject_type",
        "subject_id",
        "source_system",
        "source_instance",
        "source_entity_id",
        "collector_service",
        "collector_host",
        "host",
        "service",
    ):
        value = getattr(item, name)
        limit = {
            "subject_id": 128,
            "host": 128,
            "service": 128,
            "source_system": 64,
        }.get(name, 256)
        if value is not None and len(str(value)) > limit:
            raise ValueError(f"overlong {name} (max {limit} characters)")
    if item.tags and len(item.tags) > 32:
        raise ValueError("metric exceeds 32 tags")
    for key, value in (item.tags or {}).items():
        if len(str(key)) > 256 or len(str(value)) > 256:
            raise ValueError("overlong tag key or value (max 256 characters)")


def has_control_characters(text: str) -> bool:
    return _CONTROL_CHARACTERS.search(text) is not None


def _validate_point_text(item: MetricPoint) -> None:
    # Check raw identities before stripping/folding or cloning tags.
    for name in (
        "metric",
        "subject_type",
        "subject_id",
        "source_system",
        "source_instance",
        "source_entity_id",
        "collector_service",
        "collector_host",
        "host",
        "service",
    ):
        value = getattr(item, name)
        if value is not None and has_control_characters(str(value)):
            raise ValueError("metric identity contains unsupported control characters")
    for key, value in (item.tags or {}).items():
        if has_control_characters(str(key)) or has_control_characters(str(value)):
            raise ValueError("metric identity contains unsupported control characters")


def normalize_metric_point(item: MetricPoint) -> NormalizedMetricPoint:
    if isinstance(item, NormalizedMetricPoint):
        # Ingest, InfluxDB write and registry each need normalized points.
        return item
    _validate_point_dimensions(item)
    _validate_point_text(item)
    metric_name = str(item.metric).strip()
    if not metric_name:
        raise ValueError("metric is required")

    subject_type = str(item.subject_type).strip().lower()
    if subject_type not in SubjectType.ALL:
        raise ValueError(
            f"Unknown subject_type {item.subject_type!r}; expected one of "
            f"{sorted(SubjectType.ALL)}"
        )

    subject_id = normalize_subject_id(str(item.subject_id))
    source_system = _normalize_dimension_value(
        item.source_system,
        field_name="source_system",
    )
    source_instance = _normalize_dimension_value(
        item.source_instance,
        field_name="source_instance",
        fallback="default",
    )
    collector_service = _normalize_dimension_value(
        item.collector_service,
        field_name="collector_service",
    )
    collector_host = _normalize_dimension_value(
        item.collector_host,
        field_name="collector_host",
    )
    source_entity_id = (
        str(item.source_entity_id).strip()
        if item.source_entity_id is not None
        else None
    )
    if source_entity_id == "":
        source_entity_id = None

    host: str | None = item.host
    if subject_type == SubjectType.HOST:
        if host is None or not str(host).strip():
            host = subject_id
        else:
            normalized_host = normalize_subject_id(str(host))
            if normalized_host != subject_id:
                raise ValueError(
                    "host compatibility tag must equal subject_id when subject_type=host"
                )
            host = normalized_host
    else:
        host = None

    service = str(item.service).strip() if item.service is not None else None
    if service == "":
        service = None

    normalized_tags = (
        {str(key): str(value) for key, value in item.tags.items()} if item.tags else {}
    )

    value = float(item.value)
    if not math.isfinite(value):
        raise ValueError(f"metric value must be finite, got {item.value!r}")

    return NormalizedMetricPoint(
        ts=_ensure_utc(item.ts),
        metric=metric_name,
        value=value,
        subject_type=subject_type,
        subject_id=subject_id,
        source_system=source_system,
        source_instance=source_instance,
        source_entity_id=source_entity_id,
        collector_service=collector_service,
        collector_host=collector_host,
        host=host,
        service=service,
        tags=normalized_tags,
    )


def _build_client() -> InfluxDBClient:
    if not settings.INFLUX_URL:
        raise InfluxConfigurationError("Influx setting missing: INFLUX_URL is required")

    token = settings.INFLUX_TOKEN
    org = settings.INFLUX_ORG
    if settings.INFLUX_API_MODE == "v3":
        token = token or "dev-influxdb3-token"
        org = org or settings.INFLUX_BUCKET or "graphyard"
    elif not token or not org:
        raise InfluxConfigurationError(
            "Influx settings missing: INFLUX_URL, INFLUX_TOKEN, INFLUX_ORG are required"
        )

    return InfluxDBClient(
        url=settings.INFLUX_URL,
        token=token,
        org=org,
        timeout=settings.INFLUX_TIMEOUT_MS,
    )


# Independent of inactivity timeouts. Both successful and error bodies count.
FLUX_QUERY_MAX_BODY_BYTES = 10 * 1024 * 1024
FLUX_QUERY_TOTAL_TIMEOUT_SECONDS = 30.0
WRITE_MAX_BODY_BYTES = 64 * 1024
WRITE_TOTAL_TIMEOUT_SECONDS = 30.0
ERROR_DIAGNOSTIC_BYTES = 1024


@cache
def _tls_context() -> ssl.SSLContext:
    """Loading the CA bundle for every request would cost milliseconds each."""
    return httpx.create_ssl_context(trust_env=False)


async def _v2_exchange(
    path: str,
    params: dict[str, str],
    body: bytes,
    *,
    write: bool = False,
    operation_timeout_seconds: float | None = None,
) -> bytes:
    # Keep lazy configuration validation and v3 development defaults.
    with _build_client() as config:
        token = config.token
        host = config.url.removesuffix("/")
    limit = WRITE_MAX_BODY_BYTES if write else FLUX_QUERY_MAX_BODY_BYTES
    total = WRITE_TOTAL_TIMEOUT_SECONDS if write else FLUX_QUERY_TOTAL_TIMEOUT_SECONDS
    label = "write" if write else "Flux"
    if operation_timeout_seconds is None:
        operation_timeout_seconds = settings.INFLUX_TIMEOUT_MS / 1000
    operation_timeout = operation_timeout_seconds or None
    Timeout(total=operation_timeout)  # preserve client timeout validation
    if operation_timeout is not None and operation_timeout * 1e9 >= 2**63:
        raise OverflowError("timestamp out of range for platform time_t")
    deadline = time.monotonic() + total
    parsed = parse_url(f"{host}/api/v2/{path}?{urlencode(params)}")
    if parsed.scheme and parsed.scheme not in {"http", "https"}:
        raise URLSchemeUnknown(parsed.scheme)
    if not parsed.host:
        raise LocationParseError("No host specified.")
    url = parsed.url if parsed.scheme else "http://" + parsed.url
    diagnostic = bytearray()
    try:
        async with asyncio.timeout(total):
            async with httpx.AsyncClient(
                timeout=operation_timeout,
                trust_env=False,
                verify=_tls_context(),
            ) as client:
                client.headers.clear()
                async with client.stream(
                    "POST",
                    url,
                    content=body,
                    headers={
                        "Accept-Encoding": "identity",
                        "Accept": "application/json",
                        "Content-Type": "text/plain" if write else "application/json",
                        "Authorization": f"Token {token}",
                        "User-Agent": "influxdb-client-python/1.50.0",
                    },
                ) as response:
                    result = bytearray()
                    async for chunk in response.aiter_bytes():
                        diagnostic.extend(
                            chunk[: ERROR_DIAGNOSTIC_BYTES - len(diagnostic)]
                        )
                        if time.monotonic() >= deadline:
                            raise TimeoutError
                        if len(result) + len(chunk) > limit:
                            raise InfluxTransferError(
                                f"InfluxDB {label} response exceeded decoded byte limit"
                            )
                        result.extend(chunk)
                    if time.monotonic() >= deadline:
                        raise TimeoutError
                    if not response.is_success:
                        # Preserve 404 fallback only after a complete bounded read.
                        raise ApiException(
                            http_resp=HTTPResponse(
                                status=response.status_code,
                                reason=response.reason_phrase,
                                body=bytes(result[:ERROR_DIAGNOSTIC_BYTES]),
                                headers=dict(response.headers),
                            )
                        )
                    return bytes(result)
    except (TimeoutError, httpx.HTTPError, InfluxTransferError) as err:
        if isinstance(err, TimeoutError):
            message = f"InfluxDB {label} response exceeded total deadline"
        elif isinstance(err, InfluxTransferError):
            message = str(err)
        else:
            message = f"InfluxDB {label} request failed: {type(err).__name__}"
        if write:
            if not isinstance(err, (httpx.ConnectError, httpx.ConnectTimeout)):
                message += "; write acceptance uncertain; not retried"
            if diagnostic:
                message += ": " + bytes(diagnostic).decode("utf-8", errors="replace")
        if isinstance(err, httpx.ConnectTimeout):
            raise ConnectTimeoutError(message) from err
        if isinstance(err, httpx.ConnectError):
            cause: BaseException | None = err
            while cause is not None:
                if isinstance(cause, ssl.SSLError):
                    raise ApiException(
                        status=0, reason="SSLError\nTLS handshake failed"
                    ) from err
                if isinstance(cause, socket.gaierror):
                    raise NameResolutionError(parsed.host, None, cause) from err  # type: ignore[arg-type]
                cause = cause.__cause__
            raise NewConnectionError(None, message) from err  # type: ignore[arg-type]
        if isinstance(err, httpx.TimeoutException):
            raise ReadTimeoutError(None, None, message) from err  # type: ignore[arg-type]
        if isinstance(err, httpx.HTTPError):
            raise ProtocolError(message) from err
        raise InfluxTransferError(message) from err


# Match the Rust parser's retained-output envelope, including map cell overhead.
_FLUX_MAX_EXPANDED_BYTES = 16 * 1024 * 1024
_FLUX_MAX_RECORDS = 100_000
_FLUX_MAX_CELLS = 500_000


def _admit_flux_csv(body: bytes) -> None:
    """Check expanded defaults before the library materializes retained tables."""
    column_count = 0
    defaults: list[str] = []
    label_costs: list[int] = []
    default_sizes: list[int] = []
    new_table = False
    expanded = records = cells = 0
    for row in csv.reader(StringIO(body.decode("utf-8"))):
        if not row:
            continue
        token = row[0]
        if token in {"#datatype", "#group", "#default"}:
            if not new_table:
                column_count = 0
                defaults = []
                new_table = True
            if token == "#datatype":
                column_count += len(row) - 1
            elif token == "#default":
                defaults = row[1:]
            continue
        if new_table:
            labels = row[1:]
            duplicates = len(labels) - len(set(labels))
            if duplicates:
                logger.warning("InfluxDB Flux duplicate_columns count=%d", duplicates)
                raise InfluxConfigurationError("InfluxDB Flux duplicate column labels")
            label_costs = [
                64 + len(label.encode("utf-8")) for label in labels[:column_count]
            ]
            default_sizes = [
                len(value.encode("utf-8")) for value in defaults[:column_count]
            ]
            new_table = False
            continue
        records += 1
        if records > _FLUX_MAX_RECORDS:
            raise InfluxTransferError("InfluxDB Flux response exceeded record limit")
        for i in range(column_count):
            value = row[i + 1] if i + 1 < len(row) else ""
            expanded += label_costs[i] if i < len(label_costs) else 64 + len("None")
            if value:
                expanded += len(value.encode("utf-8"))
            elif i < len(default_sizes):
                expanded += default_sizes[i]
            cells += 1
            if expanded > _FLUX_MAX_EXPANDED_BYTES or cells > _FLUX_MAX_CELLS:
                raise InfluxTransferError(
                    "InfluxDB Flux response exceeded expanded cell limit"
                )


def _query_flux_tables(flux: str):
    payload = {
        "extern": {"imports": [], "body": []},
        "query": flux,
        "dialect": {
            "header": True,
            "delimiter": ",",
            "annotations": ["datatype", "group", "default"],
            "commentPrefix": "#",
            "dateTimeFormat": "RFC3339",
        },
    }
    body = asyncio.run(
        _v2_exchange(
            "query", {"org": settings.INFLUX_ORG}, json.dumps(payload).encode()
        )
    )
    _admit_flux_csv(body)
    # Use the client library's annotated CSV parser on the admitted response.
    parser = FluxCsvParser(
        HTTPResponse(body=BytesIO(body), preload_content=False),
        serialization_mode=FluxSerializationMode.tables,
    )
    list(parser.generator())
    return parser.table_list()


def write_influx_points(
    points: list[Point], *, bucket: str, timeout_seconds: float | None = None
) -> None:
    """Write prepared InfluxDB points using the shared bounded transport.

    ``timeout_seconds`` replaces ``INFLUX_TIMEOUT_MS`` for this write (``0``
    disables it, as there); the fixed ``WRITE_TOTAL_TIMEOUT_SECONDS`` cap
    still applies.
    """
    kwargs = (
        {}
        if timeout_seconds is None
        else {"operation_timeout_seconds": timeout_seconds}
    )
    asyncio.run(
        _v2_exchange(
            "write",
            {
                "org": settings.INFLUX_ORG,
                "bucket": bucket,
                "precision": "ns",
            },
            "\n".join(p.to_line_protocol() for p in points).encode(),
            write=True,
            **kwargs,
        )
    )


def _write_batch(points: list[Point]) -> None:
    write_influx_points(points, bucket=settings.INFLUX_BUCKET)


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def _flux_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("${", "\\${")


def _flux_record_access(key: str) -> str:
    # Use bracket access to safely handle arbitrary tag keys.
    return f'r["{_flux_escape(key)}"]'


def _sql_escape(value: str) -> str:
    return value.replace("'", "''")


def _sql_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise InfluxConfigurationError(f"Unsupported SQL identifier: {name}")
    return f'"{name}"'


def _fmt_utc_query_ts(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


def write_points(points: list[MetricPoint]) -> int:
    if not points:
        return 0

    total_points = len(points)
    influx_points: list[Point] = []
    rejected_points = 0
    for item in points:
        try:
            normalized = normalize_metric_point(item)
            if settings.INFLUX_API_MODE == "auto" and not (
                _AUTO_TIMESTAMP_MIN <= normalized.ts <= _AUTO_TIMESTAMP_MAX
            ):
                raise ValueError("timestamp outside common InfluxDB v2/v3 domain")
        except ValueError as err:
            logger.error(
                "Metric point validation failed metric=%s subject_type=%s subject_id=%s: %s",
                item.metric,
                item.subject_type,
                item.subject_id,
                err,
            )
            rejected_points += 1
            continue

        point = Point(settings.INFLUX_MEASUREMENT)
        point = (
            point.tag("metric", normalized.metric)
            .tag("subject_type", normalized.subject_type)
            .tag("subject_id", normalized.subject_id)
            .tag("source_system", normalized.source_system)
            .tag("source_instance", normalized.source_instance)
            .tag("collector_service", normalized.collector_service)
            .tag("collector_host", normalized.collector_host)
        )
        if normalized.source_entity_id:
            point = point.tag("source_entity_id", normalized.source_entity_id)
        if normalized.host:
            point = point.tag("host", normalized.host)
        if normalized.service:
            point = point.tag("service", normalized.service)
        if normalized.tags:
            for key, value in normalized.tags.items():
                if key in _RESERVED_TAG_KEYS:
                    logger.warning(
                        "Ignoring custom tag override for reserved key %s", key
                    )
                    continue
                point = point.tag(str(key), str(value))

        point = point.field("value", float(normalized.value))
        point = point.time(_ensure_utc(normalized.ts))
        influx_points.append(point)

    if not influx_points:
        if rejected_points:
            logger.warning(
                "metrics_write_rejected category=normalization rejected_points=%s written_points=0 total_points=%s",
                rejected_points,
                total_points,
            )
        return 0

    _write_batch(influx_points)

    if rejected_points:
        logger.warning(
            "metrics_write_rejected category=normalization rejected_points=%s written_points=%s total_points=%s",
            rejected_points,
            len(influx_points),
            total_points,
        )

    return len(influx_points)


def query_range(
    metric_name: str,
    start: datetime,
    stop: datetime,
    *,
    host: str | None = None,
    service: str | None = None,
    subject_type: str | None = None,
    subject_id: str | None = None,
    tags: dict[str, str] | None = None,
) -> list[MetricSample]:
    try:
        start, stop = _ensure_utc(start), _ensure_utc(stop)
    except (ValueError, OverflowError):
        raise InfluxConfigurationError("Invalid InfluxDB query window") from None
    if start >= stop:
        raise InfluxConfigurationError(
            "Invalid InfluxDB query window: start must precede stop"
        )

    mode = settings.INFLUX_API_MODE
    if mode == "v3":
        return _query_range_v3_sql(
            metric_name,
            start,
            stop,
            host=host,
            service=service,
            subject_type=subject_type,
            subject_id=subject_id,
            tags=tags,
        )

    if mode == "auto":
        try:
            return _query_range_v2_flux(
                metric_name,
                start,
                stop,
                host=host,
                service=service,
                subject_type=subject_type,
                subject_id=subject_id,
                tags=tags,
            )
        except Exception as err:  # noqa: BLE001
            if not _is_v2_query_missing(err):
                raise
            return _query_range_v3_sql(
                metric_name,
                start,
                stop,
                host=host,
                service=service,
                subject_type=subject_type,
                subject_id=subject_id,
                tags=tags,
            )

    return _query_range_v2_flux(
        metric_name,
        start,
        stop,
        host=host,
        service=service,
        subject_type=subject_type,
        subject_id=subject_id,
        tags=tags,
    )


def _validate_query_selection(
    samples: list[MetricSample],
    metric_name: str,
    start: datetime,
    stop: datetime,
    *,
    host: str | None,
    service: str | None,
    subject_type: str | None,
    subject_id: str | None,
    tags: dict[str, str] | None,
) -> list[MetricSample]:
    dimensions_requested = {
        "host": host,
        "service": service,
        "subject_type": subject_type,
        "subject_id": subject_id,
    }
    filters = [(key, value) for key, value in dimensions_requested.items() if value]
    filters.extend((str(key), str(value)) for key, value in (tags or {}).items())
    for sample in samples:
        dimensions = {name: getattr(sample, name) for name in _RESERVED_TAG_KEYS}
        dimensions.update(sample.tags)
        if (
            sample.metric != metric_name
            or not (start <= sample.ts < stop)
            or any(dimensions.get(key) != value for key, value in filters)
        ):
            raise InfluxConfigurationError(_QUERY_SELECTION_MISMATCH)
    return samples


def _is_v2_query_missing(err: Exception) -> bool:
    if isinstance(err, ApiException):
        return err.status == 404
    return False


def _query_range_v2_flux(
    metric_name: str,
    start: datetime,
    stop: datetime,
    *,
    host: str | None = None,
    service: str | None = None,
    subject_type: str | None = None,
    subject_id: str | None = None,
    tags: dict[str, str] | None = None,
) -> list[MetricSample]:
    """Query Flux with the UTC bounds prepared by query_range."""
    clauses = [
        f'r._measurement == "{_flux_escape(settings.INFLUX_MEASUREMENT)}"',
        'r._field == "value"',
        f'{_flux_record_access("metric")} == "{_flux_escape(metric_name)}"',
    ]
    if host:
        clauses.append(f'{_flux_record_access("host")} == "{_flux_escape(host)}"')
    if service:
        clauses.append(f'{_flux_record_access("service")} == "{_flux_escape(service)}"')
    if subject_type:
        clauses.append(
            f'{_flux_record_access("subject_type")} == "{_flux_escape(subject_type)}"'
        )
    if subject_id:
        clauses.append(
            f'{_flux_record_access("subject_id")} == "{_flux_escape(subject_id)}"'
        )
    if tags:
        for key, value in tags.items():
            clauses.append(
                f'{_flux_record_access(str(key))} == "{_flux_escape(str(value))}"'
            )

    filter_clause = " and ".join(clauses)
    flux = (
        f'from(bucket: "{_flux_escape(settings.INFLUX_BUCKET)}")\n'
        f"  |> range(start: {_fmt_utc_query_ts(start)}, stop: {_fmt_utc_query_ts(stop)})\n"
        f"  |> filter(fn: (r) => {filter_clause})\n"
        '  |> sort(columns: ["_time"], desc: false)'
    )

    samples: list[MetricSample] = []
    tables = _query_flux_tables(flux)

    for table in tables:
        for record in table.records:
            try:
                value = record.get_value()
                record_time = record.get_time()
            except KeyError:
                raise InfluxConfigurationError("Invalid InfluxDB query row") from None
            if value is None or not isinstance(record_time, datetime):
                raise InfluxConfigurationError("Invalid InfluxDB query row")
            try:
                record_time = _ensure_utc(record_time)
            except (ValueError, OverflowError):
                raise InfluxConfigurationError(
                    "Invalid InfluxDB query timestamp"
                ) from None
            samples.append(
                MetricSample(
                    ts=record_time,
                    value=_parse_query_value(value),
                    host=str(record.values.get("host", "")),
                    metric=str(record.values.get("metric", "")),
                    service=(
                        str(record.values.get("service"))
                        if record.values.get("service") is not None
                        else None
                    ),
                    subject_type=(
                        str(record.values.get("subject_type"))
                        if record.values.get("subject_type") is not None
                        else None
                    ),
                    subject_id=(
                        str(record.values.get("subject_id"))
                        if record.values.get("subject_id") is not None
                        else None
                    ),
                    source_system=(
                        str(record.values.get("source_system"))
                        if record.values.get("source_system") is not None
                        else None
                    ),
                    source_instance=(
                        str(record.values.get("source_instance"))
                        if record.values.get("source_instance") is not None
                        else None
                    ),
                    source_entity_id=(
                        str(record.values.get("source_entity_id"))
                        if record.values.get("source_entity_id") is not None
                        else None
                    ),
                    collector_service=(
                        str(record.values.get("collector_service"))
                        if record.values.get("collector_service") is not None
                        else None
                    ),
                    collector_host=(
                        str(record.values.get("collector_host"))
                        if record.values.get("collector_host") is not None
                        else None
                    ),
                    tags={
                        str(key): str(tag_value)
                        for key, tag_value in record.values.items()
                        if key
                        not in {
                            "result",
                            "table",
                            "_start",
                            "_stop",
                            "_time",
                            "_value",
                            "_field",
                            "_measurement",
                            "host",
                            "service",
                            "metric",
                            "subject_type",
                            "subject_id",
                            "source_system",
                            "source_instance",
                            "source_entity_id",
                            "collector_service",
                            "collector_host",
                        }
                    },
                )
            )

    return _validate_query_selection(
        samples,
        metric_name,
        start,
        stop,
        host=host,
        service=service,
        subject_type=subject_type,
        subject_id=subject_id,
        tags=tags,
    )


_V3_NON_TAG_COLUMNS = frozenset(
    {
        "time",
        "value",
        "host",
        "service",
        "metric",
        "subject_type",
        "subject_id",
        "source_system",
        "source_instance",
        "source_entity_id",
        "collector_service",
        "collector_host",
    }
)


# Fixed evaluation limits, independent of the per-operation transport timeout.
SQL_QUERY_MAX_BODY_BYTES = 10 * 1024 * 1024
SQL_QUERY_TOTAL_TIMEOUT_SECONDS = 30.0


async def _read_v3_sql_rows(payload: dict[str, str], headers: dict[str, str]) -> Any:
    deadline = time.monotonic() + SQL_QUERY_TOTAL_TIMEOUT_SECONDS
    try:
        async with asyncio.timeout(SQL_QUERY_TOTAL_TIMEOUT_SECONDS):
            async with httpx.AsyncClient(
                timeout=max(1.0, settings.INFLUX_TIMEOUT_MS / 1000)
            ) as client:
                async with client.stream(
                    "POST",
                    f"{settings.INFLUX_URL.rstrip('/')}/api/v3/query_sql",
                    json=payload,
                    headers={**headers, "Accept-Encoding": "identity"},
                ) as response:
                    if response.status_code == 404:
                        raise InfluxConfigurationError(
                            "InfluxDB v3 SQL endpoint not found. "
                            "Set INFLUX_API_MODE=v2 for InfluxDB 2."
                        )
                    response.raise_for_status()
                    if response.headers.get(
                        "Content-Encoding", ""
                    ).strip().lower() not in ("", "identity"):
                        raise InfluxConfigurationError(
                            "InfluxDB SQL query failed: unsupported response encoding"
                        )
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        if time.monotonic() >= deadline:
                            raise TimeoutError
                        if len(body) + len(chunk) > SQL_QUERY_MAX_BODY_BYTES:
                            raise InfluxConfigurationError(
                                "InfluxDB SQL response exceeds the 10 MiB decoded byte limit"
                            )
                        body.extend(chunk)
                    try:
                        rows = json.loads(body)
                    except (ValueError, RecursionError) as err:
                        raise InfluxConfigurationError(
                            "InfluxDB SQL query failed: invalid JSON"
                        ) from err
                    # JSON decoding is synchronous; check its elapsed time too.
                    if time.monotonic() >= deadline:
                        raise TimeoutError
                    return rows
    except TimeoutError as err:
        raise InfluxConfigurationError(
            "InfluxDB SQL response exceeded the 30-second total deadline"
        ) from err
    except httpx.HTTPStatusError as err:
        raise InfluxConfigurationError(
            f"InfluxDB SQL query failed: HTTP {err.response.status_code}"
        ) from err
    except httpx.HTTPError as err:
        raise InfluxConfigurationError(
            f"InfluxDB SQL query failed: {type(err).__name__}"
        ) from err
    except ValueError as err:
        raise InfluxConfigurationError(
            f"InfluxDB SQL query failed: {type(err).__name__}"
        ) from err


def _query_range_v3_sql(
    metric_name: str,
    start: datetime,
    stop: datetime,
    *,
    host: str | None = None,
    service: str | None = None,
    subject_type: str | None = None,
    subject_id: str | None = None,
    tags: dict[str, str] | None = None,
) -> list[MetricSample]:
    """Query SQL with the UTC bounds prepared by query_range."""
    where_clauses = [
        f"time >= '{_sql_escape(_fmt_utc_query_ts(start))}'",
        f"time < '{_sql_escape(_fmt_utc_query_ts(stop))}'",
        f"metric = '{_sql_escape(metric_name)}'",
    ]
    if host:
        where_clauses.append(f"host = '{_sql_escape(host)}'")
    if service:
        where_clauses.append(f"service = '{_sql_escape(service)}'")
    if subject_type:
        where_clauses.append(f"subject_type = '{_sql_escape(subject_type)}'")
    if subject_id:
        where_clauses.append(f"subject_id = '{_sql_escape(subject_id)}'")
    if tags:
        for key, tag_value in tags.items():
            where_clauses.append(
                f"{_sql_identifier(str(key))} = '{_sql_escape(str(tag_value))}'"
            )

    measurement = _sql_identifier(settings.INFLUX_MEASUREMENT)
    # Select every column so custom tags (for example ``mountpoint``) come
    # back and multi-series condition results can be split per series.
    sql = (
        "select * "
        f"from {measurement} "
        f"where {' and '.join(where_clauses)} "
        "order by time asc"
    )

    headers = {"Accept": "application/json"}
    if settings.INFLUX_TOKEN:
        headers["Authorization"] = f"Bearer {settings.INFLUX_TOKEN}"

    payload = {"db": settings.INFLUX_BUCKET, "q": sql}
    raw_rows = asyncio.run(_read_v3_sql_rows(payload, headers))
    if not isinstance(raw_rows, list):
        raise InfluxConfigurationError("Invalid response from InfluxDB v3 query API")

    samples: list[MetricSample] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            raise InfluxConfigurationError("Invalid InfluxDB query row")

        # Check the selection before decoding time or value, so a row outside
        # the requested metric reports the mismatch, not its content.
        metric = str(row["metric"]) if "metric" in row else None
        if metric is None or metric != metric_name:
            raise InfluxConfigurationError(_QUERY_SELECTION_MISMATCH)

        row_value = row.get("value")
        row_time = row.get("time")
        if row_value is None or not isinstance(row_time, str):
            raise InfluxConfigurationError("Invalid InfluxDB query row")

        try:
            ts = _parse_influx_ts(row_time)
        except (TypeError, ValueError, OverflowError):
            raise InfluxConfigurationError("Invalid InfluxDB query timestamp") from None

        value = _parse_query_value(row_value)

        samples.append(
            MetricSample(
                ts=ts,
                value=value,
                host=str(row.get("host", "")),
                metric=metric,
                service=(
                    str(row.get("service")) if row.get("service") is not None else None
                ),
                subject_type=(
                    str(row.get("subject_type"))
                    if row.get("subject_type") is not None
                    else None
                ),
                subject_id=(
                    str(row.get("subject_id"))
                    if row.get("subject_id") is not None
                    else None
                ),
                source_system=(
                    str(row.get("source_system"))
                    if row.get("source_system") is not None
                    else None
                ),
                source_instance=(
                    str(row.get("source_instance"))
                    if row.get("source_instance") is not None
                    else None
                ),
                source_entity_id=(
                    str(row.get("source_entity_id"))
                    if row.get("source_entity_id") is not None
                    else None
                ),
                collector_service=(
                    str(row.get("collector_service"))
                    if row.get("collector_service") is not None
                    else None
                ),
                collector_host=(
                    str(row.get("collector_host"))
                    if row.get("collector_host") is not None
                    else None
                ),
                tags={
                    str(key): str(tag_value)
                    for key, tag_value in row.items()
                    if tag_value is not None and key not in _V3_NON_TAG_COLUMNS
                },
            )
        )

    return _validate_query_selection(
        samples,
        metric_name,
        start,
        stop,
        host=host,
        service=service,
        subject_type=subject_type,
        subject_id=subject_id,
        tags=tags,
    )


def _parse_influx_ts(raw: str) -> datetime:
    normalized = raw.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def query_condition_window(
    condition: ConditionDefinition,
    *,
    now: datetime | None = None,
) -> list[MetricSample]:
    validate_condition_duration(condition.window_minutes)
    validate_condition_duration(condition.breach_minutes)
    now_utc = _ensure_utc(now or datetime.now(UTC))
    # Look back far enough to find the last sample before the breach window
    # (the carry-forward anchor, see services._is_breached_for_duration),
    # bounded by the same staleness limit the evaluator applies to it.
    # A per-condition staleness allowance longer than the window must still
    # find the newest sample, or a quiet intermittent source would read as
    # "no samples" instead of "stale but within the allowance".
    anchor_minutes = math.ceil(settings.CONDITION_DATA_STALE_WARNING_SECONDS / 60)
    stale_minutes = math.ceil(condition.stale_limit_seconds() / 60)
    lookback_minutes = max(
        condition.window_minutes,
        condition.breach_minutes + anchor_minutes,
        stale_minutes,
    )
    start = now_utc - timedelta(minutes=lookback_minutes)
    tags = {k: str(v) for k, v in condition.tags_filter.items()}
    if condition.subject_type_filter:
        tags["subject_type"] = str(condition.subject_type_filter).strip().lower()
    if condition.subject_id_filter:
        tags["subject_id"] = normalize_subject_id(condition.subject_id_filter)

    host_filter: str | None = condition.host_filter or None
    if host_filter and condition.subject_type_filter:
        if str(condition.subject_type_filter).strip().lower() != SubjectType.HOST:
            logger.warning(
                "Ignoring host_filter for non-host condition id=%s name=%s",
                condition.id,
                condition.name,
            )
            host_filter = None

    return query_range(
        condition.metric_name,
        start,
        now_utc,
        host=host_filter,
        service=condition.service_filter or None,
        tags=tags,
    )


def check_health() -> dict[str, Any]:
    client = _build_client()
    try:
        health = client.health()
        return {
            "status": str(health.status).lower(),
            "message": health.message,
            "name": health.name,
        }
    finally:
        try:
            client.close()
        except Exception as err:  # noqa: BLE001
            logger.warning(
                "InfluxDB health client cleanup failed (%s)", type(err).__name__
            )
