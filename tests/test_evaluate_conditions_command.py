from io import StringIO
from unittest.mock import Mock

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError

from graphyard.management.commands.evaluate_conditions import Command
from graphyard.models import ConditionDefinition
from graphyard.services import ConditionEvaluationRun


@pytest.mark.parametrize("failed", [0, 1])
def test_evaluate_conditions_command_handle_reports_summary(monkeypatch, failed):
    evaluate = Mock(
        return_value=ConditionEvaluationRun(
            total=3, failed=failed, published=2 - failed, superseded=1
        )
    )
    monkeypatch.setattr(
        "graphyard.management.commands.evaluate_conditions.evaluate_conditions_once",
        evaluate,
    )
    stdout = StringIO()
    command = Command(stdout=stdout, no_color=True)
    if failed:
        with pytest.raises(CommandError, match="1 condition evaluation.*failed"):
            call_command(command, condition_id=7)
        assert (
            "completed with failures (1/3) published=1 superseded=1."
            in stdout.getvalue()
        )
    else:
        call_command(command, condition_id=7)
        assert "completed (3) published=2 superseded=1." in stdout.getvalue()
    evaluate.assert_called_once_with(condition_id=7)


@pytest.mark.parametrize("failed,exit_code", [(0, 0), (1, 1)])
def test_evaluate_conditions_command_cli_exit_status(monkeypatch, failed, exit_code):
    monkeypatch.setattr(
        "graphyard.management.commands.evaluate_conditions.evaluate_conditions_once",
        lambda **kwargs: ConditionEvaluationRun(
            total=3, failed=failed, published=2 - failed, superseded=1
        ),
    )
    monkeypatch.setattr(Command, "check", lambda *args, **kwargs: None)
    monkeypatch.setattr("django.db.connections.close_all", lambda: None)
    stdout, stderr = StringIO(), StringIO()
    command = Command(stdout=stdout, stderr=stderr, no_color=True)
    if exit_code:
        with pytest.raises(SystemExit) as error:
            command.run_from_argv(["manage.py", "evaluate_conditions", "--no-color"])
        assert error.value.code == exit_code
        assert "CommandError:" in stderr.getvalue()
    else:
        command.run_from_argv(["manage.py", "evaluate_conditions", "--no-color"])
        assert not stderr.getvalue()
    assert "completed" in stdout.getvalue()


@pytest.mark.django_db
@pytest.mark.parametrize(
    "target",
    ["active", "disabled", "unknown", "0", "-1", str(2**63), str(-(2**63) - 1)],
)
def test_targeted_cli_exit_status(monkeypatch, target):
    active = ConditionDefinition.objects.create(name="active", metric_name="test")
    disabled = ConditionDefinition.objects.create(
        name="disabled", metric_name="test", enabled=False
    )
    ids = {"active": active.pk, "disabled": disabled.pk, "unknown": disabled.pk + 1}
    condition_id = ids.get(target, target)
    monkeypatch.setattr("graphyard.influx.query_condition_window", lambda *a, **k: [])
    monkeypatch.setattr(Command, "check", lambda *args, **kwargs: None)
    monkeypatch.setattr("django.db.connections.close_all", lambda: None)
    stdout, stderr = StringIO(), StringIO()
    command = Command(stdout=stdout, stderr=stderr, no_color=True)
    argv = ["manage.py", "evaluate_conditions", "--condition-id", str(condition_id)]
    if target == "active":
        command.run_from_argv(argv)
        assert (
            stdout.getvalue().strip()
            == "Condition evaluation completed (1) published=1 superseded=0."
        )
        assert not stderr.getvalue()
    else:
        with pytest.raises(SystemExit) as error:
            command.run_from_argv(argv)
        assert error.value.code == 1
        assert (
            stderr.getvalue().strip() == "CommandError: No matching enabled condition."
        )
        assert not stdout.getvalue()


@pytest.mark.django_db
def test_empty_full_scan_succeeds():
    stdout = StringIO()
    call_command("evaluate_conditions", stdout=stdout)
    assert (
        stdout.getvalue().strip()
        == "Condition evaluation completed (0) published=0 superseded=0."
    )


@pytest.mark.django_db
def test_targeted_call_command_accepts_a_string_id(monkeypatch):
    active = ConditionDefinition.objects.create(name="active", metric_name="test")
    monkeypatch.setattr("graphyard.influx.query_condition_window", lambda *a, **k: [])
    stdout = StringIO()
    call_command("evaluate_conditions", condition_id=str(active.pk), stdout=stdout)
    assert (
        stdout.getvalue().strip()
        == "Condition evaluation completed (1) published=1 superseded=0."
    )


@pytest.mark.django_db
@pytest.mark.parametrize("change", ["edit", "delete", "newer"])
def test_full_scan_reports_superseded_success(monkeypatch, change):
    from graphyard import services
    from graphyard.models import PipelineHeartbeat

    first = ConditionDefinition.objects.create(name="first", metric_name="test")
    second = ConditionDefinition.objects.create(name="second", metric_name="test")

    def evaluate(condition, now):
        if condition.pk == first.pk:
            row = ConditionDefinition.objects.filter(pk=first.pk)
            if change == "edit":
                row.update(metric_name="updated")
            elif change == "delete":
                row.delete()
            else:
                row.update(last_evaluated=now)
        return services.ConditionEvaluation("ok", "observed", 42, now)

    monkeypatch.setattr(services, "evaluate_condition", evaluate)
    stdout = StringIO()
    call_command("evaluate_conditions", stdout=stdout)
    assert stdout.getvalue().strip() == (
        "Condition evaluation completed (2) published=1 superseded=1."
    )
    second.refresh_from_db()
    assert second.last_value == 42
    heartbeat = PipelineHeartbeat.objects.get(name="condition_evaluator")
    assert heartbeat.status == "ok"
    assert heartbeat.details == {
        "evaluated": 2,
        "failed": 0,
        "published": 1,
        "superseded": 1,
    }
