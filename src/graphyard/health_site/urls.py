from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.contrib.auth.views import LoginView, LogoutView
from django.http import HttpRequest, HttpResponse
from django.shortcuts import render
from django.urls import path
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_safe

from . import data


@never_cache
@login_required
@require_safe
def dashboard(request: HttpRequest, *, workouts: bool = False) -> HttpResponse:
    if request.user.is_staff or request.user.is_superuser:
        return HttpResponse("Kein Zugriff.", status=403)
    account = settings.HEALTH_ACCOUNTS.get(request.user.get_username())
    if not account or not account.get("bucket") or not account.get("token"):
        return HttpResponse("Kein Zugriff.", status=403)
    try:
        if workouts:
            context = data.workout_context(data.query(account, data.WORKOUTS))
            template = "workouts.html"
        else:
            context = data.weight_context(data.query(account, data.WEIGHT))
            template = "weight.html"
        return render(request, template, context)
    except Exception:
        # Even parsing or template errors may contain private values.
        return HttpResponse("Daten derzeit nicht verfügbar.", status=503)


urlpatterns = [
    path("login/", LoginView.as_view(template_name="login.html"), name="login"),
    path("logout/", LogoutView.as_view(), name="logout"),
    path("", dashboard, name="weight"),
    path("training/", dashboard, {"workouts": True}, name="workouts"),
]
