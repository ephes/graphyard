from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.contrib.auth.forms import AuthenticationForm
from django.contrib.auth.views import LoginView, LogoutView
from django.http import HttpRequest, HttpResponse, HttpResponseNotAllowed
from django.shortcuts import render
from django.urls import path, reverse
from django.views.csrf import csrf_failure as default_csrf_failure
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_http_methods

from . import dashboard as reports
from . import experiments, goals


@never_cache
def csrf_failure(request: HttpRequest, reason: str = "") -> HttpResponse:
    if request.path_info != settings.LOGIN_URL or request.method != "POST":
        return default_csrf_failure(request, reason=reason)

    # Never bind or replay a rejected POST. Django's reason can contain a URL.
    if reason.startswith(("Origin checking failed", "Referer checking failed")):
        message = "Die Herkunft der Anfrage konnte nicht bestätigt werden. Bitte öffne die Anmeldung erneut."
        form = None
    else:
        if settings.CSRF_COOKIE_NAME not in request.COOKIES:
            message = "Das Sicherheitscookie fehlt. Bitte erlaube Cookies für diese Seite und melde dich erneut an."
        else:
            message = (
                "Das Formular ist ungültig oder abgelaufen. Bitte melde dich erneut an."
            )
        form = AuthenticationForm()
    # Only retain known destinations, never a submitted redirect.
    destination = request.GET.get("next")
    next_page = (
        destination
        if destination in map(reverse, ("daily", "workouts", "goals", "experiments"))
        else ""
    )
    return render(
        request,
        "login.html",
        {"form": form, "csrf_error": message, "next": next_page},
        status=403,
    )


@never_cache
@login_required
@require_http_methods(["GET", "HEAD", "POST"])
def dashboard(
    request: HttpRequest, *, page: str = "overview", pk: int | None = None
) -> HttpResponse:
    if request.user.is_staff or request.user.is_superuser:
        return HttpResponse("Kein Zugriff.", status=403)
    username = request.user.get_username()
    account = settings.HEALTH_ACCOUNTS.get(username)
    if not account or not account.get("bucket") or not account.get("token"):
        return HttpResponse("Kein Zugriff.", status=403)
    try:
        if page == "goals":
            return goals.page(request, account)
        if page == "experiments":
            return experiments.page(request, account, pk)
        if request.method == "POST":
            return HttpResponseNotAllowed(["GET", "HEAD"])
        goal = (
            goals.running_target(request) if page in ("overview", "workouts") else None
        )
        context = reports.context(username, account, request.GET, page, goal)
        return render(
            request,
            f"{page}.html",
            context,
            status=400 if context.get("invalid") else 200,
        )
    except Exception:
        # Even parsing or template errors may contain private values.
        return HttpResponse("Daten derzeit nicht verfügbar.", status=503)


urlpatterns = [
    path("login/", LoginView.as_view(template_name="login.html"), name="login"),
    path("logout/", LogoutView.as_view(), name="logout"),
    path("", dashboard, name="overview"),
    path("gewicht/", dashboard, {"page": "weight"}, name="weight"),
    path("alltag/", dashboard, {"page": "daily"}, name="daily"),
    path("ziele/", dashboard, {"page": "goals"}, name="goals"),
    path("versuche/", dashboard, {"page": "experiments"}, name="experiments"),
    path("versuche/<int:pk>/", dashboard, {"page": "experiments"}, name="experiment"),
    path("training/", dashboard, {"page": "workouts"}, name="workouts"),
]
