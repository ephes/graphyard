"""Private WSGI site. Do not import Graphyard's settings or load its .env."""

import json
import os
from pathlib import Path

SECRET_KEY = os.environ["HEALTH_SECRET_KEY"]
ALLOWED_HOSTS = [os.environ["HEALTH_HOST"]]
HEALTH_ACCOUNTS = json.loads(os.environ["HEALTH_ACCOUNTS"])
HEALTH_ORG = os.environ["HEALTH_ORG"]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": os.environ["HEALTH_DATABASE"],
        # Quick taps arrive in parallel. A transaction that reads before it
        # writes must wait for the other one, otherwise SQLite refuses it.
        "OPTIONS": {"transaction_mode": "IMMEDIATE"},
    }
}

ROOT_URLCONF = "graphyard.health_site.urls"
INSTALLED_APPS = [
    "graphyard.health_site",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
]
MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.auth.middleware.LoginRequiredMiddleware",
]
TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "DIRS": [Path(__file__).parent / "templates"],
        "OPTIONS": {
            "context_processors": ["django.contrib.auth.context_processors.auth"]
        },
    }
]
LANGUAGE_CODE = "de"
TIME_ZONE = "Europe/Berlin"
USE_TZ = True
LOGIN_URL = "/login/"
LOGIN_REDIRECT_URL = "/"
LOGOUT_REDIRECT_URL = LOGIN_URL
SECURE_PROXY_SSL_HEADER = ("HTTP_X_FORWARDED_PROTO", "https")
SESSION_COOKIE_NAME = "__Host-health"
CSRF_COOKIE_NAME = "__Host-health-csrf"
CSRF_FAILURE_VIEW = "graphyard.health_site.urls.csrf_failure"
SESSION_COOKIE_DOMAIN = CSRF_COOKIE_DOMAIN = None
# Regular use keeps the login. Two weeks without a visit end it.
SESSION_SAVE_EVERY_REQUEST = True
SESSION_COOKIE_SECURE = CSRF_COOKIE_SECURE = True
SESSION_COOKIE_HTTPONLY = CSRF_COOKIE_HTTPONLY = True
# Neither request exceptions nor client diagnostics belong in the journal.
LOGGING = {
    "version": 1,
    "handlers": {"discard": {"class": "logging.NullHandler"}},
    "loggers": {
        name: {"handlers": ["discard"], "propagate": False}
        for name in ("django", "django.server", "httpx", "httpcore")
    },
}
