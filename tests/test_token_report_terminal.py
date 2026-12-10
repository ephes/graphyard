"""Synthetic hostile identities stay data in terminal output and shell operands."""

from io import StringIO
import shlex

import pytest
from django.core.management import call_command
from django.db import connection
from django.utils import timezone

from graphyard.management.commands.create_ingest_token import Command as CreateToken
from graphyard.token_scope import parse_host_scope_text
from graphyard.models import IngestToken, IngestTokenHostUsage


@pytest.mark.django_db
@pytest.mark.parametrize(
    "command", ["report_ingest_token_hosts", "report_ingest_token_bindings"]
)
def test_terminal_controls_never_reach_operator_output(command):
    name = "invented\x1b]0;spoof\x07\r\n\t\x85\x9b"
    host = "invented\x1b[2J\n\r\x7f\x9b;$(printf hacked)'\"\n"
    token = IngestToken.objects.create(
        name=name, token_hash="never-print", bound_subject_id=host
    )
    now = timezone.now()
    IngestTokenHostUsage.objects.create(
        token=token, host_id=host, first_seen_at=now, last_seen_at=now
    )
    output = StringIO()
    call_command(command, stdout=output)
    text = output.getvalue()
    assert all(ord(c) >= 32 and not 127 <= ord(c) <= 159 for c in text if c != "\n"), (
        repr(text)
    )
    assert "\\x1b" in text and "\\x0a" in text
    if command.endswith("_hosts"):
        assert "suggested --host-scope" not in text
        assert "no suggestion" in text
    token.refresh_from_db()
    assert token.name == name and token.bound_subject_id == host
    assert token.host_usage.get().host_id == host


@pytest.mark.django_db
def test_suggested_scope_round_trips_through_issuance_parsers():
    token = IngestToken.objects.create(name="invented", token_hash="never-print")
    now = timezone.now()
    for host in ["Lab-A.Example", "lab_b"]:
        IngestTokenHostUsage.objects.create(
            token=token, host_id=host, first_seen_at=now, last_seen_at=now
        )
    output = StringIO()
    call_command("report_ingest_token_hosts", stdout=output)
    (suggestion,) = (
        line.removeprefix("  suggested ")
        for line in output.getvalue().splitlines()
        if line.startswith("  suggested ")
    )
    parser = CreateToken().create_parser("manage.py", "create_ingest_token")
    args = parser.parse_args(["--name", "replacement", *shlex.split(suggestion)])
    # Row order follows the database collation; the entries themselves must match.
    assert sorted(parse_host_scope_text(",".join(args.host_scope))) == [
        "lab-a.example",
        "lab_b",
    ]


@pytest.mark.django_db
@pytest.mark.parametrize(
    "host", ["lab,a", "lab a", "lab ", "lab-*", "*", "lab';$(echo)"]
)
def test_one_unrepresentable_host_withholds_entire_suggestion(host):
    token = IngestToken.objects.create(name="invented", token_hash="never-print")
    now = timezone.now()
    for identifier in [host, "safe-host"]:
        IngestTokenHostUsage.objects.create(
            token=token, host_id=identifier, first_seen_at=now, last_seen_at=now
        )
    output = StringIO()
    call_command("report_ingest_token_hosts", stdout=output)
    text = output.getvalue()
    assert f"  {host}  last_seen=" in text and "  safe-host  last_seen=" in text
    assert "suggested --host-scope" not in text
    assert "no suggestion" in text and "exact" in text


@pytest.mark.django_db
def test_nul_cannot_mint_a_lossy_shell_operand():
    if connection.vendor == "postgresql":
        pytest.skip("PostgreSQL text cannot store NUL; the SQLite case covers it")
    token = IngestToken.objects.create(name="invented", token_hash="never-print")
    now = timezone.now()
    IngestTokenHostUsage.objects.create(
        token=token, host_id="invented\0suffix", first_seen_at=now, last_seen_at=now
    )
    output = StringIO()
    call_command("report_ingest_token_hosts", stdout=output)
    assert "\\x00" in output.getvalue() and "\0" not in output.getvalue()
    assert "suggested --host-scope" not in output.getvalue()
