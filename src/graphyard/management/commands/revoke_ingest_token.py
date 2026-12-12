from __future__ import annotations

from django.core.management.base import BaseCommand, CommandError
from django.db import connections
from django.utils import timezone

from graphyard.credential_database import credential_database
from graphyard.models import IngestToken
from graphyard.token_reports import terminal_text


class Command(BaseCommand):
    help = "Revoke (disable) an ingest token by id or name"

    def add_arguments(self, parser) -> None:
        parser.add_argument("--database", choices=tuple(connections), default=None)
        parser.add_argument("--id", type=int, help="Token id")
        parser.add_argument("--name", help="Token name")

    def handle(self, *args, **options) -> None:
        token_id: int | None = options.get("id")
        name: str | None = options.get("name")

        if token_id is None and not name:
            raise CommandError("Provide --id or --name")

        alias = credential_database((IngestToken,), options["database"])
        enabled = IngestToken.objects.using(alias).filter(enabled=True)
        queryset = enabled
        if token_id is not None:
            queryset = queryset.filter(id=token_id)
        if name is not None:
            # An empty --name next to --id is a selector too and must match.
            queryset = queryset.filter(name=name)

        token = queryset.values_list("pk", "name").first()
        if token is None:
            raise CommandError("No matching enabled token found")

        pk, stored_name = token
        updated = enabled.filter(pk=pk, name=stored_name).update(
            enabled=False, revoked_at=timezone.now()
        )
        if not updated:
            raise CommandError("No matching enabled token found")

        self.stdout.write(
            self.style.SUCCESS(
                f"Revoked token id={pk} name={terminal_text(stored_name)}"
            )
        )
