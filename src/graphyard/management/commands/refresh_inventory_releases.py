import json
import os
import stat
import fcntl
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from graphyard.inventory_releases import definitions, plan_registry, refresh


class Command(BaseCommand):
    help = "Refresh explicitly registered public release metadata; never connect to inventory hosts."

    def add_arguments(self, parser):
        parser.add_argument("--file", required=True, type=Path)
        modes = parser.add_mutually_exclusive_group()
        modes.add_argument(
            "--check", action="store_true", help="Validate the registry file."
        )
        modes.add_argument(
            "--plan",
            action="store_true",
            help="Preview source changes against the local database.",
        )
        parser.add_argument("--force", action="store_true")

    def handle(self, *args, **options):
        try:
            raw = options["file"].read_bytes()
            if len(raw) > 1024 * 1024:
                raise ValueError("Registry too large")
            data = json.loads(raw)
            registry = definitions(data)
        except (OSError, ValueError, TypeError) as exc:
            raise CommandError("Invalid release registry") from exc
        if options["check"]:
            self.stdout.write("Release registry valid; no requests or database changes")
            return
        if options["plan"]:
            changes = plan_registry(registry)
            if not changes:
                self.stdout.write("No release source changes")
            for key, change in changes:
                effect = ""
                if change in ("changed", "reactivated"):
                    effect = (
                        " (reset cached version, check times and error before lookup)"
                    )
                elif change == "removed":
                    effect = " (disable source and retain cached evidence)"
                self.stdout.write(f"{change} {key}{effect}")
            return
        fd = os.open(
            settings.BASE_DIR / ".inventory-releases.lock",
            os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW,
            0o600,
        )
        with os.fdopen(fd, "r+") as lock:
            info = os.fstat(lock.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or info.st_mode & 0o077
            ):
                raise CommandError("Unsafe release refresh lock")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise CommandError("Release refresh already running") from exc
            result = refresh(data, force=options["force"])
        state = "completed" if result.complete else "incomplete"
        self.stdout.write(
            f"Release refresh {state}; {result.failures} failed sources; "
            f"{result.skipped} skipped sources"
        )
        if not result.complete:
            raise CommandError(
                "Release refresh incomplete: elapsed budget, superseded registry or unpublished result"
            )
        if result.failures:
            raise CommandError("Some release sources could not be checked")
