from types import SimpleNamespace
from datetime import datetime, timezone
import sqlite3

from app.services.manual_fencing_mode_binding import (
    bind_fencing_mode,
)
from unittest.mock import Mock

import pytest

from app.services import manual_fencing_live_validation as service


@pytest.fixture
def context(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "AWS_COMPUTE",
    )

    acquired = datetime.now(timezone.utc)

    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys=ON")
    db.execute(
        "CREATE TABLE recovery_events "
        "(event_id TEXT PRIMARY KEY)"
    )
    db.execute(
        "INSERT INTO recovery_events VALUES ('event-1')"
    )
    db.commit()

    db.execute("BEGIN IMMEDIATE")

    bind_fencing_mode(
        connection=db,
        event_id="event-1",
        incident_id="incident-1",
        lock_acquired_at=acquired.isoformat(),
        baseline_id="baseline-1",
    )

    db.commit()

    evidence = SimpleNamespace(
        baseline_id="baseline-1",
        operation=SimpleNamespace(
            lock_acquired_at=acquired,
        ),
        authority="ADMINISTRATOR_ATTESTATION",
        independently_verified=False,
        write_block_confirmed=True,
        replacement_prevention_confirmed=True,
        alternative_compute_isolated=True,
        continued_fencing_confirmed=True,
        aws_checks_complete=True,
        historical_wal_satisfied=True,
    )

    loader = Mock(return_value=evidence)

    observer = Mock(return_value=(
        "UNKNOWN",
        "AWS_MANAGED_FENCING_CHECKS_COMPLETE; test",
    ))

    monkeypatch.setattr(
        service,
        "load_manual_fencing_predecessor",
        loader,
    )

    monkeypatch.setattr(
        service,
        "observe_manual_fencing",
        observer,
    )

    values = {
        "connection": db,
        "process_lock": Mock(spec=["assert_owned"]),
        "request": SimpleNamespace(
            event_id="event-1",
            incident_id="incident-1",
        ),
        "attempt_id": "test-attempt",
        "lock_acquired_at": acquired,
    }

    try:
        yield values, evidence, loader, observer
    finally:
        db.close()


def test_accepted(context):
    values, evidence, loader, observer = context

    result = service.assess_live_manual_fencing(**values)

    assert result.accepted is True
    assert result.independently_verified is False
    assert result.execution_authorized is False
    assert loader.call_count == 2
    observer.assert_called_once()


@pytest.mark.parametrize("status,reason", [
    ("FAIL", "AWS active"),
    ("UNKNOWN", "AWS unavailable"),
    ("PASS", "Unexpected authority"),
    ("UNKNOWN", ""),
])
def test_aws_failure(context, status, reason):
    values, evidence, loader, observer = context

    observer.return_value = (status, reason)

    assert service.assess_live_manual_fencing(
        **values
    ).accepted is False


@pytest.mark.parametrize("field", [
    "write_block_confirmed",
    "replacement_prevention_confirmed",
    "alternative_compute_isolated",
    "continued_fencing_confirmed",
    "aws_checks_complete",
    "historical_wal_satisfied",
])
def test_missing_confirmation(context, field):
    values, evidence, loader, observer = context

    setattr(evidence, field, False)

    assert service.assess_live_manual_fencing(
        **values
    ).accepted is False

    observer.assert_not_called()


def test_context_changed(context):
    values, evidence, loader, observer = context

    loader.side_effect = [
        evidence,
        object(),
    ]

    assert service.assess_live_manual_fencing(
        **values
    ).accepted is False


def test_lock_lost(context):
    values, evidence, loader, observer = context

    values["process_lock"].assert_owned.side_effect = (
        PermissionError("Lock lost")
    )

    assert service.assess_live_manual_fencing(
        **values
    ).accepted is False

    observer.assert_not_called()


def test_expired(context, monkeypatch):
    values, evidence, loader, observer = context

    clock = Mock(side_effect=[0, 31])

    monkeypatch.setattr(
        service,
        "monotonic",
        clock,
    )

    assert service.assess_live_manual_fencing(
        **values
    ).accepted is False


def test_fencing_mode_changed_blocks(context, monkeypatch):
    values, evidence, loader, observer = context

    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "CNPG_DATABASE",
    )

    result = service.assess_live_manual_fencing(**values)

    assert result.accepted is False
    observer.assert_not_called()


def test_fencing_mode_missing_blocks(context):
    values, evidence, loader, observer = context

    db = values["connection"]
    db.execute("DROP TABLE manual_fencing_mode_bindings")
    db.commit()

    result = service.assess_live_manual_fencing(**values)

    assert result.accepted is False
    observer.assert_not_called()


def test_fencing_mode_changed_during_observation(
    context, monkeypatch
):
    values, evidence, loader, observer = context

    def observe(**kwargs):
        monkeypatch.setenv(
            "ELDERBERRY_MANUAL_FENCING_MODE",
            "CNPG_DATABASE",
        )
        return (
            "UNKNOWN",
            "AWS_MANAGED_FENCING_CHECKS_COMPLETE; test",
        )

    observer.side_effect = observe

    result = service.assess_live_manual_fencing(**values)

    assert result.accepted is False
    observer.assert_called_once()
