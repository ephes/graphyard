from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.contrib.auth.forms import AuthenticationForm
from django.contrib.auth.views import LoginView, LogoutView
from django.http import HttpRequest, HttpResponse, HttpResponseNotAllowed
from django.shortcuts import render
from django.urls import path, reverse
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_http_methods

from . import dashboard as reports
from . import experiments, goals


def message(
    request: HttpRequest, status: int, heading: str, text: str, link: str = ""
) -> HttpResponse:
    """A short notice that keeps the navigation and the way to log out."""
    context = {"heading": heading, "text": text, "link": link}
    return render(request, "message.html", context, status=status)


@never_cache
def csrf_failure(request: HttpRequest, reason: str = "") -> HttpResponse:
    if request.path_info != settings.LOGIN_URL:
        # Usually a page from before the last login in another tab.
        gone = request.path_info == reverse("logout")
        return message(
            request,
            403,
            "Nicht gespeichert",
            "Diese Seite war nicht mehr aktuell, deshalb wurde nichts geändert. Lade sie neu und versuche es noch einmal.",
            link=reverse("overview") if gone else request.path,
        )

    # Never bind or replay a rejected POST. Django's reason can contain a URL.
    if reason.startswith(("Origin checking failed", "Referer checking failed")):
        error = "Die Herkunft der Anfrage konnte nicht bestätigt werden. Bitte öffne die Anmeldung erneut."
        form = None
    else:
        if settings.CSRF_COOKIE_NAME not in request.COOKIES:
            error = "Das Sicherheitscookie fehlt. Bitte erlaube Cookies für diese Seite und melde dich erneut an."
        else:
            error = (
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
        {"form": form, "csrf_error": error, "next": next_page},
        status=403,
    )


def no_access(request: HttpRequest) -> HttpResponse:
    return message(
        request, 403, "Kein Zugriff", "Dieses Konto hat hier keine eigenen Daten."
    )


@never_cache
@login_required
@require_http_methods(["GET", "HEAD", "POST"])
def dashboard(
    request: HttpRequest, *, page: str = "overview", pk: int | None = None
) -> HttpResponse:
    if request.user.is_staff or request.user.is_superuser:
        return no_access(request)
    username = request.user.get_username()
    account = settings.HEALTH_ACCOUNTS.get(username)
    if not account or not account.get("bucket") or not account.get("token"):
        return no_access(request)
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
        return message(
            request,
            503,
            "Daten derzeit nicht verfügbar",
            "Versuch es in ein paar Minuten noch einmal.",
        )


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
