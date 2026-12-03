import inspect
from unittest.mock import Mock

import pytest

from test_recovery_live_gate_factory import config
from test_recovery_runtime_verifier_factory import (
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from tools import run_bound_recovery_worker as entry
from tools.run_recovery_worker import main as actual_main


@pytest.fixture
def arguments(config):
    return {
        "runtime_config": config,
        "provider": Mock(),
        "write_evidence_provider": Mock(),
        "dns_evidence_provider": Mock(),
        "external_evidence_provider": Mock(),
        "probe": Mock(),
        "approved": True,
    }


def test_actual_runtime_binding(
    monkeypatch, arguments
):
    worker = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )

    result = entry.run_bound_worker(**arguments)

    assert result is worker.return_value

    worker.assert_called_once()

    kwargs = worker.call_args.kwargs

    inspect.signature(actual_main).bind(**kwargs)

    assert (
        kwargs["runtime_config"]
        is arguments["runtime_config"]
    )

    assert callable(kwargs["dispatch_provider"])


@pytest.mark.parametrize("approval", [
    False, None, 1, "true",
])
def test_unapproved_startup_blocked(
    monkeypatch, arguments, approval
):
    worker = Mock()
    factory = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )
    monkeypatch.setattr(
        entry, "build_bound_live_runtime", factory
    )

    arguments["approved"] = approval

    with pytest.raises(PermissionError):
        entry.run_bound_worker(**arguments)

    worker.assert_not_called()
    factory.assert_not_called()


@pytest.mark.parametrize("dependency", [
    "provider",
    "write_evidence_provider",
    "dns_evidence_provider",
    "external_evidence_provider",
    "probe",
])
def test_missing_dependency_blocks_startup(
    monkeypatch, arguments, dependency
):
    worker = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )

    arguments[dependency] = None

    with pytest.raises(PermissionError):
        entry.run_bound_worker(**arguments)

    worker.assert_not_called()


@pytest.mark.parametrize("dependency", [
    "write_evidence_provider",
    "dns_evidence_provider",
    "external_evidence_provider",
])
def test_invalid_evidence_provider(
    monkeypatch, arguments, dependency
):
    worker = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )

    arguments[dependency] = object()

    with pytest.raises(TypeError):
        entry.run_bound_worker(**arguments)

    worker.assert_not_called()


@pytest.mark.parametrize("argv", [
    ["worker"],
    ["worker", "--service-id", "test-service"],
    ["worker", "--approve-live-startup"],
    ["worker", "--check-config"],
    [
        "worker",
        "--check-config",
        "--approve-live-startup",
        "--service-id",
        "test-service",
    ],
])
def test_direct_cli_startup_blocked(
    monkeypatch, capsys, argv
):
    import sys

    configured_worker = Mock()
    worker = Mock()

    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(
        entry,
        "run_configured_live_worker",
        configured_worker,
    )
    monkeypatch.setattr(entry, "worker_main", worker)

    with pytest.raises(SystemExit) as exc:
        entry.main()

    assert exc.value.code == 2
    assert "error:" in capsys.readouterr().err

    configured_worker.assert_not_called()
    worker.assert_not_called()
