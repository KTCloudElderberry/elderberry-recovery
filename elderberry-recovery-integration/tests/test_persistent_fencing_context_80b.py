from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.services import persistent_fencing_interlock as interlock


REASONS = (
    "LIVE_FENCING_INTERLOCK_REQUIRED",
    "POSTGRES_LIVE_INTERLOCK_REQUIRED",
    "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
    "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
)


class _ProcessLock:
    def assert_owned(self):
        return None


@pytest.fixture(autouse=True)
def isolated_interlock_dependencies(monkeypatch):
    # Test-only environment. Never modifies operational configuration.
    monkeypatch.setenv("ELDERBERRY_AUTO_RECOVERY_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_AUTO_EXECUTION_ENABLED", "true")

    # Isolate journal discovery for legacy evidence contract tests.
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    journal = Mock(
        spec=RecoveryExecutionJournalRepository
    )

    journal.list_locked_operations.return_value = ()

    monkeypatch.setattr(
        "app.db.recovery_execution_journal_repository."
        "RecoveryExecutionJournalRepository",
        Mock(return_value=journal),
    )

    # Isolate administrator attestation lookup from evidence lookup tests.
    monkeypatch.setattr(
        interlock,
        "load_administrator_confirmation",
        lambda **kwargs: {
            "baseline_id": "test-baseline",
            "confirmed_at": "2026-11-30T00:00:00+00:00",
        },
    )


@pytest.fixture(params=REASONS)
def context(request):
    reason = request.param

    connection = object()
    process_lock = _ProcessLock()

    recovery_request = SimpleNamespace(
        event_id="test-event",
        incident_id="test-incident",
    )

    if reason == "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED":
        runtime = SimpleNamespace(
            connection=connection,
            process_lock=process_lock,
        )
    else:
        runtime = SimpleNamespace(
            _connection=connection,
            _process_lock=process_lock,
        )

    return (
        reason,
        recovery_request,
        runtime,
        connection,
        process_lock,
    )


def test_evidence_context_forwarded(context, monkeypatch):
    reason, request, runtime, connection, lock = context

    lookup = Mock(return_value={
        "historical_conditions_satisfied": True,
        "persistent_fencing_verified": False,
        "execution_authorized": False,
    })

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=runtime,
        )

    lookup.assert_called_once_with(
        connection=connection,
        process_lock=lock,
        event_id=request.event_id,
        incident_id=request.incident_id,
    )


@pytest.mark.parametrize("error_type", [
    PermissionError,
    RuntimeError,
    ValueError,
])
def test_lookup_failure_blocks(
    context, monkeypatch, error_type
):
    reason, request, runtime, _, _ = context

    failure = error_type("synthetic failure")
    lookup = Mock(side_effect=failure)

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(
        PermissionError, match=reason
    ) as caught:
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=runtime,
        )

    assert caught.value.__cause__ is failure
    lookup.assert_called_once()


def test_missing_request_identity(context, monkeypatch):
    reason, _, runtime, _, _ = context

    lookup = Mock()

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=SimpleNamespace(),
            runtime=runtime,
        )

    lookup.assert_not_called()


def test_missing_runtime_dependency(context, monkeypatch):
    reason, request, _, _, _ = context

    lookup = Mock()

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=SimpleNamespace(),
        )

    lookup.assert_not_called()


def test_untrusted_positive_evidence_blocks(
    context, monkeypatch
):
    reason, request, runtime, _, _ = context

    lookup = Mock(return_value={
        "historical_conditions_satisfied": True,
        "persistent_fencing_verified": True,
        "execution_authorized": True,
    })

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=runtime,
        )

    lookup.assert_called_once()


@pytest.mark.parametrize("missing", [
    "request",
    "runtime",
])
def test_missing_context_blocks(
    context, monkeypatch, missing
):
    reason, request, runtime, _, _ = context

    lookup = Mock()

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=None if missing == "request" else request,
            runtime=None if missing == "runtime" else runtime,
        )

    lookup.assert_not_called()


@pytest.mark.parametrize(
    "evidence",
    [
        {
            "persistent_fencing_verified": False,
            "execution_authorized": False,
        },
        {
            "persistent_fencing_verified": True,
            "execution_authorized": False,
        },
        {
            "persistent_fencing_verified": None,
            "execution_authorized": False,
        },
        {
            "execution_authorized": False,
        },
        {
            "persistent_fencing_verified": True,
            "execution_authorized": True,
        },
        {
            "persistent_fencing_verified": True,
            "execution_authorized": None,
        },
        {
            "persistent_fencing_verified": True,
        },
    ],
)
def test_disconnected_verifier_rejects_all_evidence_shapes(
    context, monkeypatch, evidence
):
    reason, request, runtime, _, _ = context

    payload = {
        "baseline_id": "test-baseline",
        "historical_conditions_satisfied": True,
        "observed_at": "2026-11-30T01:00:00+00:00",
        **evidence,
    }

    lookup = Mock(return_value=payload)

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(PermissionError, match=reason):
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=runtime,
        )

    lookup.assert_called_once()


def test_journal_discovery_failure_blocks(
    context, monkeypatch
):
    reason, request, runtime, _, _ = context

    failure = RuntimeError(
        "Synthetic journal discovery failure"
    )

    journal = Mock()
    journal.list_locked_operations.side_effect = failure

    monkeypatch.setattr(
        "app.db.recovery_execution_journal_repository."
        "RecoveryExecutionJournalRepository",
        Mock(return_value=journal),
    )

    lookup = Mock()

    monkeypatch.setattr(
        interlock,
        "inspect_persistent_fencing_evidence",
        lookup,
    )

    with pytest.raises(
        PermissionError, match=reason
    ) as caught:
        interlock.require_persistent_fencing(
            reason=reason,
            request=request,
            runtime=runtime,
        )

    assert caught.value.__cause__ is failure
    journal.list_locked_operations.assert_called_once()
    lookup.assert_not_called()
