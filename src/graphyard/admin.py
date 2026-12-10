from __future__ import annotations

import copy
import json
import sqlite3
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from django.contrib import admin
from django import forms
from django.forms import ModelForm
from django.utils.crypto import constant_time_compare, salted_hmac
from django.db import OperationalError, connections, router, transaction
from django.core.exceptions import ValidationError
from django.http import HttpResponse

from .models import (
    ConditionDefinition,
    HostRegistry,
    IngestToken,
    IngestTokenHostUsage,
    MetricCollectionSpec,
    PipelineHeartbeat,
    ServiceRegistry,
    SubjectRegistry,
)
from .token_scope import is_scoped, is_valid_stored_scope, parse_host_scope_text

_SECRET_CONFIG_KEYS = {
    "access_token",
    "bearer_token",
    "basic_password",
    "password",
    "token",
    "api_key",
}


def _redact_url_credentials(value: str, mask: str) -> str:
    """Mask userinfo, query values and fragment of an absolute URL string."""
    if "://" not in value:
        return value
    try:
        # Collectors strip surrounding whitespace before they use a URL.
        parts = urlsplit(value.strip())
    except ValueError:
        parts = None
    if parts is None or not parts.netloc:
        return mask  # Fail closed: an unparsable URL may still carry secrets.
    netloc = parts.netloc
    if "@" in netloc:
        netloc = f"{mask}@{netloc.rsplit('@', 1)[1]}"
    query = (
        "&".join(
            f"{item.split('=', 1)[0]}={mask}" if "=" in item else mask
            for item in parts.query.split("&")
        )
        if parts.query
        else ""
    )
    fragment = mask if parts.fragment else ""
    return urlunsplit((parts.scheme, netloc, parts.path, query, fragment))


def _redact_urls(value: Any, mask: str) -> Any:
    if isinstance(value, str):
        return _redact_url_credentials(value, mask)
    if isinstance(value, dict):
        return {key: _redact_urls(item, mask) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact_urls(item, mask) for item in value]
    return value


class DefinitionAdminForm(ModelForm):
    """Signed, row-bound definition revision; never save runner-owned fields."""

    definition_revision = forms.CharField(widget=forms.HiddenInput, required=False)
    CONFLICT = "Definition changed. Reload this page before editing again."
    revision_fields: tuple[str, ...] = ()

    def _definition_fields(self) -> tuple[str, ...]:
        return tuple(name for name in self.fields if name != "definition_revision")

    def _revision(self, row: Any) -> str:
        values = {
            name: row._meta.get_field(name).to_python(
                getattr(row, row._meta.get_field(name).attname)
            )
            for name in (*self._definition_fields(), *self.revision_fields)
        }
        values.update(pk=row.pk)
        if hasattr(row, "updated_at"):
            values["updated_at"] = str(row.updated_at)
        # A keyed MAC, never a bare hash: the payload includes unredacted
        # secrets while every other input is visible on the change page.
        return salted_hmac(
            f"graphyard.admin.definition_revision:{row._meta.label_lower}",
            json.dumps(values, sort_keys=True, default=str),
            algorithm="sha256",
        ).hexdigest()

    def _revision_matches(self, submitted: Any, row: Any) -> bool:
        return isinstance(submitted, str) and constant_time_compare(
            submitted, self._revision(row)
        )

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        if self.instance.pk:
            self.initial["definition_revision"] = self._revision(self.instance)

    def _current(self) -> Any:
        alias = router.db_for_write(type(self.instance), instance=self.instance)
        rows = type(self.instance).objects.using(alias)
        # Django admin holds its POST transaction from validation through save.
        if connections[alias].in_atomic_block:
            rows = rows.select_for_update()
        return rows.filter(pk=self.instance.pk).first()

    def clean(self) -> dict[str, Any]:
        data = super().clean()
        if self.instance.pk:
            current = self._current()
            if current is None or not self._revision_matches(
                data.get("definition_revision"), current
            ):
                raise forms.ValidationError(self.CONFLICT)
        return data

    def save(self, commit: bool = True) -> Any:
        if not commit or not self.instance.pk:
            return super().save(commit=commit)
        # Preserve ModelForm.save's refusal to persist invalid bound forms.
        super().save(commit=False)
        alias = router.db_for_write(type(self.instance), instance=self.instance)
        with transaction.atomic(using=alias):
            current = self._current()
            if current is None or not self._revision_matches(
                self.cleaned_data.get("definition_revision"), current
            ):
                raise forms.ValidationError(self.CONFLICT)
            fields = self._definition_fields()
            if hasattr(current, "updated_at"):
                fields = (*fields, "updated_at")
            self.instance.save(using=alias, update_fields=fields)
        return self.instance


class DefinitionAdmin(admin.ModelAdmin):
    def save_model(self, request: Any, obj: Any, form: Any, change: bool) -> None:
        form.save()


class MetricCollectionSpecAdminForm(DefinitionAdminForm):
    REDACTED = "********"

    class Meta:
        model = MetricCollectionSpec
        fields = ("name", "enabled", "spec_type", "interval_seconds", "config")

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._existing_config: dict[str, Any] = {}
        if (
            self.instance
            and self.instance.pk
            and isinstance(self.instance.config, dict)
        ):
            self._existing_config = copy.deepcopy(self.instance.config)
            self.initial["config"] = self._redact_config(self.instance.config)
            # A view-only change page builds the form without editable fields.
            if "config" in self.fields:
                self.fields["config"].help_text = (
                    "Sensitive keys are masked as ******** in existing specs. "
                    "Leave masked values unchanged to keep existing secrets."
                )

    @classmethod
    def _redact_config(cls, config: dict[str, Any]) -> dict[str, Any]:
        redacted: dict[str, Any] = copy.deepcopy(config)
        for key in _SECRET_CONFIG_KEYS:
            # Collectors stringify non-string secrets (``0`` becomes "0").
            if redacted.get(key) not in (None, ""):
                redacted[key] = cls.REDACTED
        return redacted

    def clean_config(self) -> dict[str, Any]:
        config = self.cleaned_data["config"]
        if not isinstance(config, dict):
            return config

        merged = copy.deepcopy(config)
        current = self._current() if self.instance.pk else None
        existing = current.config if current is not None else self._existing_config
        for key in _SECRET_CONFIG_KEYS:
            if merged.get(key) == self.REDACTED and key in existing:
                merged[key] = existing[key]
        return merged


class IngestTokenAdminForm(DefinitionAdminForm):
    revision_fields = ("token_hash", "revoked_at")
    host_scope = forms.CharField(
        required=False,
        widget=forms.Textarea(attrs={"rows": 4, "cols": 60}),
        help_text=(
            "Host identifiers this token may write metrics for, separated by "
            "commas, spaces or new lines. Exact names, or a prefix with one "
            "trailing '*' (for example 'web-*'). Empty means unrestricted. "
            "Checked against subject_id and collector_host of every point."
        ),
    )

    class Meta:
        model = IngestToken
        fields = ("name", "enabled", "host_scope", "bound_subject_id")

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        scope = self.instance.host_scope if self.instance else None
        if isinstance(scope, list):
            self.initial["host_scope"] = "\n".join(str(entry) for entry in scope)

    def clean_host_scope(self) -> list[str]:
        return parse_host_scope_text(self.cleaned_data.get("host_scope") or "")


class CurrentStateAdmin(DefinitionAdmin):
    """Convert stale-save and SQLite writer contention into a reload refusal."""

    def changeform_view(self, request, object_id=None, form_url="", extra_context=None):
        try:
            return super().changeform_view(request, object_id, form_url, extra_context)
        except ValidationError as error:
            if request.method != "POST" or error.messages != [
                DefinitionAdminForm.CONFLICT
            ]:
                raise
        except OperationalError as error:
            alias = router.db_for_write(self.model)
            code = getattr(error.__cause__, "sqlite_errorcode", 0)
            if (
                request.method != "POST"
                or connections[alias].vendor != "sqlite"
                or code & 0xFF not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            ):
                raise
        # Outside Django admin's rolled-back POST transaction. Do not retry a
        # security edit or expose storage diagnostics, and do not read again.
        return HttpResponse(
            "Change not saved. Reload this page before editing again.", status=409
        )


@admin.register(IngestToken)
class IngestTokenAdmin(CurrentStateAdmin):
    form = IngestTokenAdminForm
    list_display = (
        "id",
        "name",
        "enabled",
        "host_scope_display",
        "bound_subject_id",
        "last_used_at",
        "created_at",
        "revoked_at",
    )
    search_fields = ("name",)
    list_filter = ("enabled",)
    readonly_fields = ("token_hash", "created_at", "last_used_at", "revoked_at")

    @admin.display(description="Host scope")
    def host_scope_display(self, obj: IngestToken) -> str:
        scope = obj.host_scope
        if not is_scoped(scope):
            return "unrestricted"
        if not is_valid_stored_scope(scope):
            return "invalid (allows nothing)"
        return ", ".join(str(entry) for entry in scope)


@admin.register(IngestTokenHostUsage)
class IngestTokenHostUsageAdmin(admin.ModelAdmin):
    list_display = ("token", "host_id", "first_seen_at", "last_seen_at")
    search_fields = ("token__name", "host_id")
    list_select_related = ("token",)

    def has_add_permission(self, request: Any) -> bool:
        return False

    def has_change_permission(self, request: Any, obj: Any = None) -> bool:
        return False


class RegistryAdmin(CurrentStateAdmin):
    identity_fields: tuple[str, ...] = ()
    readonly_fields: tuple[str, ...] = ("last_seen_at",)

    def get_readonly_fields(self, request, obj=None):
        return (*self.readonly_fields, *(self.identity_fields if obj else ()))


class HostRegistryAdminForm(DefinitionAdminForm):
    revision_fields = ("host_id",)

    class Meta:
        model = HostRegistry
        fields = ("host_id", "display_name", "grafana_url", "enabled")


class ServiceRegistryAdminForm(DefinitionAdminForm):
    revision_fields = ("service_id", "host_id")

    class Meta:
        model = ServiceRegistry
        fields = ("service_id", "host", "display_name", "grafana_url", "enabled")


class SubjectRegistryAdminForm(DefinitionAdminForm):
    revision_fields = ("subject_type", "subject_id")

    class Meta:
        model = SubjectRegistry
        fields = ("subject_type", "subject_id", "display_name")


@admin.register(HostRegistry)
class HostRegistryAdmin(RegistryAdmin):
    form = HostRegistryAdminForm
    identity_fields = ("host_id",)
    list_display = ("host_id", "display_name", "enabled", "last_seen_at")
    search_fields = ("host_id", "display_name")
    list_filter = ("enabled",)


@admin.register(ServiceRegistry)
class ServiceRegistryAdmin(RegistryAdmin):
    form = ServiceRegistryAdminForm
    identity_fields = ("service_id",)
    list_display = ("service_id", "display_name", "host", "enabled", "last_seen_at")
    search_fields = ("service_id", "display_name")
    list_filter = ("enabled",)


@admin.register(SubjectRegistry)
class SubjectRegistryAdmin(RegistryAdmin):
    form = SubjectRegistryAdminForm
    identity_fields = ("subject_type", "subject_id")
    readonly_fields = ("last_seen_at", "source_system")
    list_display = (
        "subject_type",
        "subject_id",
        "display_name",
        "source_system",
        "last_seen_at",
    )
    search_fields = ("subject_type", "subject_id", "display_name", "source_system")


class ConditionDefinitionAdminForm(DefinitionAdminForm):
    class Meta:
        model = ConditionDefinition
        fields = (
            "name",
            "enabled",
            "metric_name",
            "host_filter",
            "subject_type_filter",
            "subject_id_filter",
            "service_filter",
            "tags_filter",
            "operator",
            "warning_threshold",
            "critical_threshold",
            "window_minutes",
            "breach_minutes",
            "stale_after_seconds",
            "alert_when_stale",
        )


@admin.register(ConditionDefinition)
class ConditionDefinitionAdmin(DefinitionAdmin):
    form = ConditionDefinitionAdminForm
    readonly_fields = (
        "status",
        "message",
        "last_value",
        "last_evaluated",
        "created_at",
        "updated_at",
    )
    list_display = (
        "id",
        "name",
        "enabled",
        "metric_name",
        "status",
        "stale_after_seconds",
        "alert_when_stale",
        "last_evaluated",
        "updated_at",
    )
    search_fields = (
        "name",
        "metric_name",
        "host_filter",
        "subject_type_filter",
        "subject_id_filter",
        "service_filter",
    )
    list_filter = ("enabled", "status", "operator", "alert_when_stale")


@admin.register(MetricCollectionSpec)
class MetricCollectionSpecAdmin(DefinitionAdmin):
    readonly_fields = (
        "next_run_time",
        "last_run_at",
        "last_status",
        "last_error",
        "created_at",
        "updated_at",
    )
    form = MetricCollectionSpecAdminForm
    list_display = (
        "id",
        "name",
        "spec_type",
        "enabled",
        "interval_seconds",
        "next_run_time",
        "last_status",
        "last_run_at",
    )
    search_fields = ("name", "spec_type")
    list_filter = ("enabled", "spec_type", "last_status")

    def _view_only(self, request: Any, obj: Any) -> bool:
        return obj is not None and not self.has_change_permission(request, obj)

    def get_fields(self, request: Any, obj: Any = None) -> list[str]:
        fields = list(super().get_fields(request, obj))
        if not self._view_only(request, obj):
            return fields
        # Django renders a view-only page from raw model values, so never
        # list ``config`` itself there: show the masked copy instead.
        shown: list[str] = []
        for name in fields:
            name = "config_redacted" if name == "config" else name
            if name != "definition_revision" and name not in shown:
                shown.append(name)
        return shown

    def get_readonly_fields(self, request: Any, obj: Any = None) -> Any:
        readonly = super().get_readonly_fields(request, obj)
        if self._view_only(request, obj):
            return (*readonly, "config_redacted")
        return readonly

    @admin.display(description="Config")
    def config_redacted(self, obj: MetricCollectionSpec) -> str:
        config = obj.config
        if not isinstance(config, dict):
            # Fail closed: only the known dict layout has known secret keys.
            return MetricCollectionSpecAdminForm.REDACTED
        mask = MetricCollectionSpecAdminForm.REDACTED
        # View-only staff also must not read credentials embedded in URLs
        # (userinfo, query tokens), which editors see and keep on save.
        redacted = _redact_urls(
            MetricCollectionSpecAdminForm._redact_config(config), mask
        )
        # ASCII escapes keep lone surrogates from failing the UTF-8 response.
        return json.dumps(redacted, sort_keys=True)


@admin.register(PipelineHeartbeat)
class PipelineHeartbeatAdmin(admin.ModelAdmin):
    list_display = ("name", "status", "last_success", "updated_at")
    search_fields = ("name",)
    list_filter = ("status",)
    readonly_fields = ("updated_at",)
