from datetime import timedelta
from unittest.mock import Mock
import sqlite3

import pytest

from app.services import manual_fencing_journal_service as service

from test_manual_fencing_journal import payload


@pytest.fixture
def context(payload, monkeypatch):
    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    lock = Mock(spec=["assert_owned"])

    confirmation = {
        "fencing_mode": "AWS_COMPUTE",
        "baseline_id": payload["baseline_id"],
        "confirmed_at": payload["confirmed_at"].isoformat(),
        "authority": "ADMINISTRATOR_ATTESTATION",
        "administrator_confirmed": True,
        "aws_independently_verified": False,
    }

    attestation = {
        "fencing_mode": "AWS_COMPUTE",
        "baseline_id": confirmation["baseline_id"],
        "confirmed_at": confirmation["confirmed_at"],
        "authority": confirmation["authority"],
        "write_block_confirmed": True,
        "replacement_prevention_confirmed": True,
        "alternative_compute_isolated": True,
        "continued_fencing_confirmed": True,
        "independently_verified": False,
    }

    evidence = {
        "fencing_mode": "AWS_COMPUTE",
        "baseline_id": payload["baseline_id"],
        "evidence_id": payload["evidence_id"],
        "observed_at": payload["observed_at"].isoformat(),
        "aws_checks_complete": True,
        "historical_conditions_satisfied": True,
        "persistent_fencing_verified": False,
        "execution_authorized": False,
    }

    readers = {
        "load_administrator_confirmation":
            Mock(return_value=confirmation),

        "load_persistent_fencing_attestation":
            Mock(return_value=attestation),

        "inspect_persistent_fencing_evidence":
            Mock(return_value=evidence),
    }

    for name, reader in readers.items():
        monkeypatch.setattr(service, name, reader)

    yield {
        "arguments": {
            "connection": connection,
            "process_lock": lock,
            "operation": payload["operation"],
        },
        "confirmation": confirmation,
        "attestation": attestation,
        "evidence": evidence,
        "readers": readers,
        "payload": payload,
    }

    connection.close()


def build(context):
    return service.build_bound_manual_fencing_journal(
        **context["arguments"]
    )


def test_valid_bound_journal(context):
    result = build(context)

    assert result.operation == (
        context["arguments"]["operation"]
    )

    assert result.baseline_id == (
        context["confirmation"]["baseline_id"]
    )

    assert result.evidence_id == (
        context["evidence"]["evidence_id"]
    )

    assert result.authority == "ADMINISTRATOR_ATTESTATION"
    assert result.independently_verified is False
    assert result.execution_authorized is False
    assert result.promotion_authorized is False

    for reader in context["readers"].values():
        assert reader.call_count == 2


@pytest.mark.parametrize("reader", [
    "load_administrator_confirmation",
    "load_persistent_fencing_attestation",
    "inspect_persistent_fencing_evidence",
])
def test_missing_durable_record(context, reader):
    context["readers"][reader].return_value = None

    with pytest.raises(PermissionError):
        build(context)


@pytest.mark.parametrize("section,field,value", [
    ("confirmation", "administrator_confirmed", False),
    ("confirmation", "aws_independently_verified", True),
    ("attestation", "write_block_confirmed", False),
    ("attestation", "replacement_prevention_confirmed", False),
    ("attestation", "alternative_compute_isolated", False),
    ("attestation", "continued_fencing_confirmed", False),
    ("attestation", "independently_verified", True),
    ("evidence", "aws_checks_complete", False),
    ("evidence", "historical_conditions_satisfied", False),
    ("evidence", "persistent_fencing_verified", True),
    ("evidence", "execution_authorized", True),
    ("evidence", "baseline_id", "different-baseline"),
])
def test_invalid_evidence(context, section, field, value):
    context[section][field] = value

    with pytest.raises(PermissionError):
        build(context)


def test_context_change(context):
    changed = dict(context["evidence"])
    changed["evidence_id"] = "different-evidence"

    context["readers"][
        "inspect_persistent_fencing_evidence"
    ].side_effect = [
        context["evidence"],
        changed,
    ]

    with pytest.raises(
        PermissionError,
        match="FENCING_CONTEXT_CHANGED",
    ):
        build(context)


def test_stale_evidence(context):
    now = context["payload"]["recorded_at"]

    confirmed = (
        now - timedelta(seconds=60)
    ).isoformat()

    context["confirmation"]["confirmed_at"] = confirmed
    context["attestation"]["confirmed_at"] = confirmed

    context["evidence"]["observed_at"] = (
        now - timedelta(seconds=31)
    ).isoformat()

    with pytest.raises(PermissionError):
        build(context)


def test_lock_loss(context):
    context["arguments"][
        "process_lock"
    ].assert_owned.side_effect = RuntimeError("Lock lost")

    with pytest.raises(RuntimeError, match="Lock lost"):
        build(context)

    for reader in context["readers"].values():
        reader.assert_not_called()


def test_active_transaction_rejected(context):
    connection = context["arguments"]["connection"]

    connection.execute("BEGIN IMMEDIATE")

    with pytest.raises(RuntimeError, match="Idle connection"):
        build(context)

    connection.rollback()
