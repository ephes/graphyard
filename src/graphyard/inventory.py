"""Push-only inventory boundary. Never contacts producers or executes commands."""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import logging
from datetime import datetime, timedelta
from uuid import UUID

import ijson

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.core.paginator import Paginator
from django.core.exceptions import RequestDataTooBig
from django.db import OperationalError, connection, transaction
from django.db.models import Case, F, Func, IntegerField, OuterRef, Subquery, When
from django.db.models.fields.json import KeyTextTransform
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, render
from django.utils import timezone
from django.utils.dateparse import parse_datetime
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_GET, require_POST

from .database import read_snapshot as _read_snapshot
from .models import (
    HostRegistry,
    InventoryCategory,
    InventoryCredential,
    InventoryHost,
    InventorySnapshot,
)

logger = logging.getLogger(__name__)
CATEGORIES = ("packages", "units", "containers", "applications")
MAX_BYTES = 2 * 1024 * 1024
MAX_ELEMENTS = 100000
MAX_DEPTH = 16
# The C backend crashes on integer callback failures; use the public Python backend.
STREAMING_JSON = ijson.get_backend("python")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate inventory member")
        result[key] = value
    return result


def decode_report(body):
    # Stream events first: no lists/dicts are materialized until both budgets
    # pass. Object keys count too, including duplicates rejected by the decoder.
    depth = 0
    elements = 0
    wire_max_depth = MAX_DEPTH
    try:
        for event, _ in STREAMING_JSON.basic_parse(io.BytesIO(body)):
            if elements == 0 and event == "start_array":
                # Vector adds one framing level; validate the unwrapped report.
                wire_max_depth += 1
            if event in ("end_map", "end_array"):
                depth -= 1
                continue
            elements += 1
            if elements > MAX_ELEMENTS:
                raise ValueError("report element limit")
            if depth > wire_max_depth:
                raise ValueError("report nesting limit")
            if event in ("start_map", "start_array"):
                depth += 1
    except (ijson.JSONError, ArithmeticError):
        # Decimal rejects exponents outside its supported range.
        raise ValueError("invalid inventory JSON") from None
    return json.loads(body, object_pairs_hook=_unique_object)


def canonical(report):
    return json.dumps(
        report,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def authenticate(request):
    value = request.headers.get("Authorization", "")
    if not value.startswith("Bearer "):
        return None
    try:
        identifier, secret = value[7:].split(".", 1)
        if (
            not identifier.isascii()
            or not identifier.isdigit()
            or len(identifier) > 18
            or not 32 <= len(secret) <= 128
        ):
            return None
        credential = InventoryCredential.objects.select_related("host__host").get(
            pk=int(identifier), enabled=True, host__host__enabled=True
        )
    except (ValueError, InventoryCredential.DoesNotExist):
        return None
    if not hmac.compare_digest(
        credential.digest, hashlib.sha256(secret.encode()).hexdigest()
    ):
        return None
    return credential


def validate(report, now):
    if not isinstance(report, dict) or set(report) != {
        "schema_version",
        "host",
        "snapshot_id",
        "observed_at",
        "collector",
        "categories",
        "gaps",
    }:
        raise ValueError("invalid envelope fields")
    if type(report["schema_version"]) is not int or report["schema_version"] != 1:
        raise ValueError("unsupported schema")
    for name, length in [
        ("host", 128),
        ("snapshot_id", 36),
        ("observed_at", 64),
        ("collector", 128),
    ]:
        if not isinstance(report[name], str) or not 1 <= len(report[name]) <= length:
            raise ValueError("invalid identity")
    UUID(report["snapshot_id"])
    observed = parse_datetime(report["observed_at"])
    if (
        observed is None
        or timezone.is_naive(observed)
        or observed > now + timedelta(minutes=5)
    ):
        raise ValueError("timestamp must have timezone and not be in the future")
    categories = report["categories"]
    if not isinstance(categories, dict) or set(categories) != set(CATEGORIES):
        raise ValueError("all categories must be reported explicitly")
    gaps = report["gaps"]
    if (
        not isinstance(gaps, list)
        or len(gaps) > 100
        or any(not isinstance(gap, str) or len(gap) > 512 for gap in gaps)
    ):
        raise ValueError("invalid coverage gaps")
    for name, category in categories.items():
        if (
            not isinstance(category, dict)
            or set(category) - {"status", "items", "error", "partial_items"}
            or not {"status", "items"} <= set(category)
        ):
            raise ValueError("invalid category")
        if category["status"] not in ("ok", "error", "unsupported"):
            raise ValueError("invalid category status")
        if not isinstance(category["items"], list) or any(
            not isinstance(item, dict) for item in category["items"]
        ):
            raise ValueError("invalid category items")
        if category["status"] != "ok" and category["items"]:
            raise ValueError("failed category cannot contain successful items")
        if "partial_items" in category:
            partial = category["partial_items"]
            if (
                name != "applications"
                or category["status"] != "error"
                or not isinstance(partial, list)
                or any(not isinstance(item, dict) for item in partial)
            ):
                raise ValueError("invalid partial application evidence")
        if "error" in category and (
            not isinstance(category["error"], str) or len(category["error"]) > 512
        ):
            raise ValueError("invalid error")
    # Bound nesting and reject non-JSON numbers before canonical hashing/storage.
    stack = [(report, 0)]
    while stack:
        item, depth = stack.pop()
        if depth > MAX_DEPTH:
            raise ValueError("report nesting limit")
        if isinstance(item, dict):
            stack.extend((value, depth + 1) for value in item.values())
        elif isinstance(item, list):
            stack.extend((value, depth + 1) for value in item)
    return observed


@transaction.non_atomic_requests
@csrf_exempt
@require_POST
def ingest(request):
    try:
        credential = authenticate(request)
        if credential is None:
            return JsonResponse({"error": "invalid inventory credential"}, status=401)
        if request.content_type != "application/json":
            return JsonResponse({"error": "application/json required"}, status=415)
        # Limit this endpoint without lifting Django's global upload limit.
        declared = request.META.get("CONTENT_LENGTH")
        length = None
        if declared is not None:
            if not (declared.isascii() and declared.isdecimal()):
                return JsonResponse({"error": "report too large"}, status=413)
            digits = declared.lstrip("0") or "0"
            limit = str(MAX_BYTES)
            if (len(digits), digits) > (len(limit), limit):
                return JsonResponse({"error": "report too large"}, status=413)
            length = int(digits)
        body = request.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            return JsonResponse({"error": "report too large"}, status=413)
        if length is not None and len(body) != length:
            return JsonResponse({"error": "invalid inventory report"}, status=400)
        report = decode_report(body)
        # Vector JSON encoding can frame one event as a one-element array.
        if isinstance(report, list) and len(report) == 1:
            report = report[0]
        observed = validate(report, timezone.now())
        submitted_snapshot_id = report["snapshot_id"]
        report["snapshot_id"] = str(UUID(submitted_snapshot_id))
        if report["host"] != credential.host.host.host_id:
            return JsonResponse({"error": "credential host mismatch"}, status=403)
        digest = hashlib.sha256(canonical(report)).hexdigest()
        with transaction.atomic(durable=True):
            # Issuance/rotation locks this same row first. Holding it through
            # commit orders revocation against the entire admitted ingest.
            try:
                HostRegistry.objects.select_for_update().get(pk=credential.host.host_id)
                host = InventoryHost.objects.select_for_update().get(
                    pk=credential.host_id
                )
            except (HostRegistry.DoesNotExist, InventoryHost.DoesNotExist):
                return JsonResponse({"error": "credential revoked"}, status=401)
            # Recheck revocation inside the write transaction.
            if not InventoryCredential.objects.filter(
                pk=credential.pk, enabled=True, host__host__enabled=True
            ).exists():
                return JsonResponse({"error": "credential revoked"}, status=401)
            previous = (
                InventorySnapshot.objects.only("digest")
                .filter(host=host, snapshot_id=report["snapshot_id"])
                .first()
            )
            if previous:
                if not hmac.compare_digest(previous.digest, digest):
                    # Older rows hashed the wire spelling. Normalize only the
                    # stored identity for comparison; preserve historical data.
                    stored = previous.report.copy()
                    stored["snapshot_id"] = str(UUID(stored["snapshot_id"]))
                    stored_digest = hashlib.sha256(canonical(stored)).hexdigest()
                    if not hmac.compare_digest(stored_digest, digest):
                        return JsonResponse(
                            {
                                "error": "snapshot identity reused with different content"
                            },
                            status=409,
                        )
                duplicate = True
            else:
                snapshot = InventorySnapshot.objects.create(
                    host=host,
                    snapshot_id=report["snapshot_id"],
                    observed_at=observed,
                    digest=digest,
                    report=report,
                )
                # Use the same total order as host_state, including coarse clocks.
                snapshot_order = (observed, snapshot.received_at, snapshot.pk)
                observation_order = {
                    pk: (time, received, pk)
                    for pk, time, received in InventorySnapshot.objects.filter(
                        host=host
                    ).values_list("pk", "observed_at", "received_at")
                }
                for name, value in report["categories"].items():
                    category, _ = InventoryCategory.objects.get_or_create(
                        host=host, name=name
                    )
                    if (
                        category.latest_attempt_id is None
                        or snapshot_order
                        > observation_order[category.latest_attempt_id]
                    ):
                        category.latest_attempt = snapshot
                    if value["status"] == "ok" and (
                        category.latest_success_id is None
                        or snapshot_order
                        > observation_order[category.latest_success_id]
                    ):
                        category.latest_success = snapshot
                    category.save()
                # Retain recent arrivals plus every referenced last-known category.
                keep = list(
                    InventorySnapshot.objects.filter(host=host)
                    .order_by("-received_at", "-pk")
                    .values_list("pk", flat=True)[:32]
                )
                for category in InventoryCategory.objects.filter(host=host):
                    keep.extend(
                        [category.latest_attempt_id, category.latest_success_id]
                    )
                InventorySnapshot.objects.filter(host=host).exclude(
                    pk__in=[pk for pk in keep if pk]
                ).delete()
                duplicate = False
        logger.info(
            "inventory_received host=%s duplicate=%s", host.host.host_id, duplicate
        )
        return JsonResponse(
            {
                "status": "stored",
                "snapshot_id": submitted_snapshot_id,
                "duplicate": duplicate,
            }
        )
    except (ValueError, TypeError, OverflowError, RecursionError, UnicodeError):
        return JsonResponse({"error": "invalid inventory report"}, status=400)
    except RequestDataTooBig:
        return JsonResponse({"error": "report too large"}, status=413)
    except OperationalError:
        logger.warning("inventory storage unavailable")
        return JsonResponse({"error": "inventory storage unavailable"}, status=503)


def _latest_snapshot_id():
    return Subquery(
        InventorySnapshot.objects.filter(host_id=OuterRef("pk"))
        .order_by("-observed_at", "-received_at", "-pk")
        .values("pk")[:1]
    )


def _host_states(hosts, *, category_names=None):
    """Batch report evidence, omitting host-latest reports for category-only reads."""
    host_ids = [host.pk for host in hosts]
    categories = InventoryCategory.objects.filter(host_id__in=host_ids).order_by("name")
    latest_ids = {}
    if category_names is None:
        latest_ids = dict(
            InventoryHost.objects.filter(pk__in=host_ids)
            .annotate(latest_id=_latest_snapshot_id())
            .values_list("pk", "latest_id")
        )
    else:
        categories = categories.filter(name__in=category_names)
    categories = list(categories)
    identifiers = {pk for pk in latest_ids.values() if pk is not None}
    for category in categories:
        identifiers.update(
            pk for pk in (category.latest_attempt_id, category.latest_success_id) if pk
        )
    snapshots = InventorySnapshot.objects.filter(host_id__in=host_ids).in_bulk(
        identifiers
    )
    states = {host.pk: (snapshots.get(latest_ids.get(host.pk)), []) for host in hosts}
    for category in categories:
        category.latest_attempt = snapshots.get(category.latest_attempt_id)
        category.latest_success = snapshots.get(category.latest_success_id)
        states[category.host_id][1].append(category)
    return states


def host_state(host):
    """Materialize per-host report evidence in one short database snapshot."""
    with _read_snapshot():
        return _host_states([host])[host.pk]


def host_evidence(host_id):
    """Read the host's warning policy and report pointers in one snapshot."""
    with _read_snapshot():
        host = get_object_or_404(
            InventoryHost.objects.select_related("host"), host__host_id=host_id
        )
        return host, _host_states([host])[host.pk]


def host_summary(host, now, state=None):
    latest, observations = host_state(host) if state is None else state
    categories = {}
    for category in observations:
        attempt, success = category.latest_attempt, category.latest_success
        categories[category.name] = _category_summary(
            attempt.report["categories"][category.name]["status"] if attempt else None,
            attempt.observed_at if attempt else None,
            success.observed_at if success else None,
            len(success.report["categories"][category.name]["items"])
            if success
            else None,
        )
    return _host_summary(
        host,
        now,
        categories,
        latest.observed_at if latest else None,
        latest.received_at if latest else None,
        latest.report["gaps"] if latest else ["never_reported"],
    )


def _category_summary(status, observed_at, last_success_at, count):
    return {
        "status": status if observed_at is not None else "missing",
        "observed_at": observed_at.isoformat() if observed_at else None,
        "last_success_at": last_success_at.isoformat() if last_success_at else None,
        "count": count,
    }


def observation_is_fresh(
    observed_at: datetime | None, now: datetime, max_age: timedelta
) -> bool:
    return observed_at is not None and timedelta(0) <= now - observed_at <= max_age


def _host_summary(host, now, categories, observed_at, received_at, gaps):
    age = max(0, (now - observed_at).total_seconds()) if observed_at else None
    stale = age is None or age > host.warning_after_seconds
    incomplete = len(categories) != len(CATEGORIES) or any(
        value["status"] in ("error", "missing") for value in categories.values()
    )
    delivery_alert = observed_at is None or (stale and host.alert_when_stale)
    return {
        "host": host.host.host_id,
        "observed_at": observed_at.isoformat() if observed_at else None,
        "received_at": received_at.isoformat() if received_at else None,
        "stale": stale,
        "alert": incomplete or delivery_alert,
        "delivery_alert": delivery_alert,
        "coverage_alert": observed_at is not None and incomplete,
        "warning_after_seconds": host.warning_after_seconds,
        "alert_when_stale": host.alert_when_stale,
        "categories": categories,
        "gaps": gaps,
    }


def _summary_hosts():
    return InventoryHost.objects.select_related("host").annotate(
        latest_id=_latest_snapshot_id()
    )


def _summary_evidence(hosts=None):
    """Materialize only summary metadata in the caller's snapshot."""
    if hosts is None:
        hosts = list(
            _summary_hosts().filter(host__enabled=True).order_by("host__host_id")
        )
    latest = {
        pk: (observed_at, received_at, gaps)
        for pk, observed_at, received_at, gaps in InventorySnapshot.objects.filter(
            pk__in=[host.latest_id for host in hosts]
        ).values_list("pk", "observed_at", "received_at", "report__gaps")
    }
    array_length = (
        "jsonb_array_length"
        if connection.vendor == "postgresql"
        else "json_array_length"
    )
    # JSON paths come from the report schema's fixed category names.
    observations = list(
        InventoryCategory.objects.filter(host_id__in=[host.pk for host in hosts])
        .order_by("name")
        .annotate(
            attempt_status=Case(
                *(
                    When(
                        name=name,
                        then=KeyTextTransform(
                            "status", f"latest_attempt__report__categories__{name}"
                        ),
                    )
                    for name in CATEGORIES
                )
            ),
            success_count=Case(
                *(
                    When(
                        name=name,
                        then=Func(
                            f"latest_success__report__categories__{name}__items",
                            function=array_length,
                            output_field=IntegerField(),
                        ),
                    )
                    for name in CATEGORIES
                )
            ),
        )
        .values_list(
            "host_id",
            "name",
            "attempt_status",
            "latest_attempt__observed_at",
            "latest_success__observed_at",
            "success_count",
        )
    )
    return hosts, latest, observations


def _fleet_summaries(now, hosts, latest, observations):
    categories = {host.pk: {} for host in hosts}
    for host_id, name, status, observed_at, last_success_at, count in observations:
        categories[host_id][name] = _category_summary(
            status, observed_at, last_success_at, count
        )
    return [
        _host_summary(
            host,
            now,
            categories[host.pk],
            *latest.get(host.latest_id, (None, None, ["never_reported"])),
        )
        for host in hosts
    ]


def summaries(now=None):
    now = timezone.now() if now is None else now
    with _read_snapshot():
        evidence = _summary_evidence()
    return _fleet_summaries(now, *evidence)


@require_GET
def status(request):
    configured = getattr(settings, "GRAPHYARD_INVENTORY_MONITOR_TOKEN", "")
    parts = request.headers.get("Authorization", "").split()
    scheme, supplied = parts if len(parts) == 2 else ("", "")
    # Nyxmon JSON-metrics supports Basic auth. Both forms grant only this GET.
    basic = base64.b64encode(f"inventory-monitor:{configured}".encode())
    machine = bool(configured) and (
        (
            scheme.lower() == "bearer"
            and hmac.compare_digest(supplied.encode(), configured.encode())
        )
        or (scheme.lower() == "basic" and hmac.compare_digest(supplied.encode(), basic))
    )
    if not request.user.is_authenticated and not machine:
        return JsonResponse({"error": "inventory read access required"}, status=401)
    from .inventory_releases import source_health, source_health_rows

    now = timezone.now()
    with _read_snapshot():
        evidence = _summary_evidence()
        release_rows = source_health_rows()
    hosts = _fleet_summaries(now, *evidence)
    releases = source_health(now, release_rows)
    response = JsonResponse(
        {
            "schema_version": 1,
            "generated_at": now.isoformat(),
            "summary": {
                "total": len(hosts),
                "attention": sum(host["alert"] for host in hosts),
                "delivery_attention": sum(host["delivery_alert"] for host in hosts),
                "coverage_attention": sum(host["coverage_alert"] for host in hosts),
                "release_attention": releases["attention"],
                "release_total": releases["total"],
            },
            "hosts": {host["host"]: host for host in hosts},
            "releases": releases,
        }
    )
    response["Cache-Control"] = "private, no-store"
    return response


@login_required
@require_GET
def index(request):
    return render(request, "graphyard/inventory.html", {"hosts": summaries()})


def partial_application_preview(state):
    """Project untrusted nested evidence into a bounded, text-only page preview."""
    for category in state[1]:
        if category.name != "applications":
            continue
        attempt = category.latest_attempt
        if attempt is None:
            return None
        report = attempt.report["categories"]["applications"]
        partial = report.get("partial_items", [])
        if not partial:
            return None

        def text(value, limit, default=""):
            if not isinstance(value, str):
                return default
            return value[:limit] + ("…" if len(value) > limit else "")

        entries = []
        for app in partial[:50]:
            evidence = app.get("items")
            evidence = evidence if isinstance(evidence, dict) else {}
            gaps = evidence.get("coverage")
            gaps = gaps if isinstance(gaps, list) else []
            entries.append(
                {
                    "id": text(app.get("id"), 200, "Application"),
                    "status": text(app.get("status"), 40, "unknown"),
                    "version": text(evidence.get("installed_version"), 200),
                    "error": text(app.get("error"), 512),
                    "coverage": [
                        text(gap, 160, "unstructured gap; see full report")
                        for gap in gaps[:10]
                    ],
                }
            )
        return {
            "count": len(partial),
            "entries": entries,
            "snapshot": attempt.snapshot_id,
        }
    return None


@login_required
@require_GET
def detail(request, host_id):
    host, state = host_evidence(host_id)
    return render(
        request,
        "graphyard/inventory_detail.html",
        {
            "host": host_summary(host, timezone.now(), state),
            "categories": state[1],
            "latest": state[0],
            "partial_applications": partial_application_preview(state),
        },
    )


def _application_page_evidence(host_id):
    with _read_snapshot():
        host = get_object_or_404(_summary_hosts(), host__host_id=host_id)
        summary = _summary_evidence([host])
        category = InventoryCategory.objects.filter(
            host=host, name="applications"
        ).first()
        if category:
            identifiers = {
                pk
                for pk in (category.latest_attempt_id, category.latest_success_id)
                if pk is not None
            }
            snapshots = (
                InventorySnapshot.objects.filter(host=host)
                .only("snapshot_id", "observed_at")
                .annotate(application_report=F("report__categories__applications"))
                .in_bulk(identifiers)
            )
            category.latest_attempt = snapshots.get(category.latest_attempt_id)
            category.latest_success = snapshots.get(category.latest_success_id)
    return host, summary, category


@login_required
@require_GET
def application_list(request, host_id):
    from . import inventory_applications as presentation

    now = timezone.now()
    host, summary, category = _application_page_evidence(host_id)
    snapshot, basis, entries = presentation.source(
        category, report_for=lambda snapshot: snapshot.application_report
    )
    observed_at = snapshot.observed_at if snapshot else None
    latest_category = (
        category.latest_attempt.application_report
        if category and category.latest_attempt
        else {}
    )
    query = request.GET.get("q", "")[:100].strip()
    rows = list(presentation.applications(entries))
    total = len(rows)
    if query:
        rows = [
            row
            for row in rows
            if isinstance(row.get("id"), str)
            and query.casefold() in row["id"].casefold()
        ]
    page = Paginator(rows, 20).get_page(request.GET.get("page"))
    return render(
        request,
        "graphyard/inventory_applications.html",
        {
            "host": _fleet_summaries(now, *summary)[0],
            "snapshot": snapshot,
            "basis": basis,
            "observation_stale": not observation_is_fresh(
                observed_at, now, timedelta(seconds=host.warning_after_seconds)
            ),
            "latest_attempt": category.latest_attempt if category else None,
            "attempt_status": presentation.text(
                latest_category.get("status"), 40, "missing"
            ),
            "attempt_error": presentation.text(latest_category.get("error"), 512, ""),
            "rows": [
                presentation.project(
                    row,
                    host_id=host.host.host_id,
                    observed_at=observed_at,
                    now=now,
                )
                for row in page.object_list
            ],
            "page": page,
            "total": total,
            "query": query,
        },
    )


@login_required
@require_GET
def download(request, host_id, snapshot_id):
    snapshot = get_object_or_404(
        InventorySnapshot, host__host__host_id=host_id, snapshot_id=snapshot_id
    )
    response = JsonResponse(snapshot.report)
    response["Content-Disposition"] = (
        f'attachment; filename="inventory-{snapshot.snapshot_id}.json"'
    )
    return response


@login_required
@require_GET
def python_sbom(request, host_id, snapshot_id):
    from . import inventory_sbom

    snapshot = get_object_or_404(
        InventorySnapshot, host__host__host_id=host_id, snapshot_id=snapshot_id
    )
    application_id = request.GET.get("application", "")
    try:
        document = inventory_sbom.build(snapshot, application_id)
    except inventory_sbom.Unavailable as exc:
        return JsonResponse({"error": str(exc)}, status=422)
    response = JsonResponse(document, content_type="application/vnd.cyclonedx+json")
    response["Content-Disposition"] = (
        'attachment; filename="'
        + inventory_sbom.filename(application_id, snapshot.snapshot_id)
        + '"'
    )
    response["Cache-Control"] = "private, no-store"
    response["X-Content-Type-Options"] = "nosniff"
    return response


@login_required
@require_GET
def version_list(request):
    from . import inventory_releases

    now = timezone.now()
    selected_host = request.GET.get("host", "")[:128]
    query = request.GET.get("q", "")[:100].strip()
    selected_status = request.GET.get("status", "")
    # One read snapshot: release cache, host list and every pointer/report
    # generation shown on the page come from the same committed state.
    with _read_snapshot():
        sources = inventory_releases.registry()
        source_count = inventory_releases.InventoryRelease.objects.filter(
            enabled=True
        ).count()
        hosts = list(
            InventoryHost.objects.select_related("host")
            .filter(host__enabled=True)
            .order_by("host__host_id")
        )
        selected = [
            host
            for host in hosts
            if not selected_host or host.host.host_id == selected_host
        ]
        states = _host_states(
            selected, category_names=inventory_releases.VERSION_CATEGORIES
        )
    project_release = inventory_releases.release_projector(now)
    rows = []
    coverage = []
    for host in selected:
        host_rows, notes = inventory_releases.rows_for_host(
            host, sources, now, states[host.pk][1], project_release=project_release
        )
        coverage.extend({"host": host.host.host_id, "message": note} for note in notes)
        for row in host_rows:
            row["host"] = host.host.host_id
            rows.append(row)
    counts = {
        key: sum(row["status"] == key for row in rows)
        for key in ("update", "equal", "ahead", "unknown")
    }
    if selected_status in counts:
        rows = [row for row in rows if row["status"] == selected_status]
    if query:
        rows = [
            row
            for row in rows
            if query.casefold()
            in (row["application"] + " " + row["component"]).casefold()
        ]
    rows.sort(
        key=lambda row: (
            {"update": 0, "unknown": 1, "ahead": 2, "equal": 3}[row["status"]],
            row["host"],
            row["application"].casefold(),
            row["component"].casefold(),
        )
    )
    page = Paginator(rows, 50).get_page(request.GET.get("page"))
    params = request.GET.copy()
    params.pop("page", None)
    return render(
        request,
        "graphyard/inventory_versions.html",
        {
            "page": page,
            "counts": counts,
            "coverage": coverage,
            "hosts": hosts,
            "selected_host": selected_host,
            "selected_status": selected_status,
            "query": query,
            "params": params.urlencode(),
            "source_count": source_count,
        },
    )
