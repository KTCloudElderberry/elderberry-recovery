from datetime import datetime, timedelta, timezone

import pytest

from app.services.manual_fencing_authority import (
    assess_manual_fencing_authority,
)


@pytest.fixture
def context():
    now = datetime.now(timezone.utc)

    confirmation = {
        "fencing_mode": "AWS_COMPUTE",
        "authority": "ADMINISTRATOR_ATTESTATION",
        "administrator_confirmed": True,
        "aws_independently_verified": False,
        "baseline_id": "baseline-test",
        "confirmed_at": (
            now - timedelta(seconds=20)
        ).isoformat(),
    }

    evidence = {
        "fencing_mode": "AWS_COMPUTE",
        "evidence_id": "evidence-test",
        "baseline_id": "baseline-test",
        "observed_at": now.isoformat(),
        "aws_checks_complete": True,
        "historical_conditions_satisfied": True,
        "execution_authorized": False,
        "persistent_fencing_verified": False,
    }

    return {
        "confirmation": confirmation,
        "evidence": evidence,
        "attestation": {
            "baseline_id": confirmation["baseline_id"],
            "confirmed_at": confirmation["confirmed_at"],
            "authority": confirmation["authority"],
            "write_block_confirmed": True,
            "replacement_prevention_confirmed": True,
            "alternative_compute_isolated": True,
            "continued_fencing_confirmed": True,
            "independently_verified": False,
        },
        "now": now,
    }


def test_valid_manual_authority(context):
    result = assess_manual_fencing_authority(**context)

    assert result.accepted is True
    assert result.authority == "ADMINISTRATOR_ATTESTATION"
    assert result.independently_verified is False
    assert result.execution_authorized is False


@pytest.mark.parametrize(
    "field",
    ["confirmation", "evidence"],
)
def test_missing_record(context, field):
    context[field] = None

    assert not assess_manual_fencing_authority(
        **context
    ).accepted


@pytest.mark.parametrize(
    "record,field,value",
    [
        ("confirmation", "authority", "AWS_VERIFIED"),
        ("confirmation", "administrator_confirmed", False),
        ("confirmation", "administrator_confirmed", 1),
        ("confirmation", "aws_independently_verified", True),
        ("confirmation", "baseline_id", ""),
        ("evidence", "baseline_id", "different"),
        ("evidence", "evidence_id", ""),
        ("evidence", "aws_checks_complete", False),
        ("evidence", "aws_checks_complete", None),
        ("evidence", "aws_checks_complete", 1),
        ("evidence", "historical_conditions_satisfied", False),
        ("evidence", "execution_authorized", True),
        ("evidence", "persistent_fencing_verified", True),
        ("evidence", "observed_at", "invalid"),
    ],
)
def test_invalid_authority(
    context, record, field, value
):
    context[record][field] = value

    result = assess_manual_fencing_authority(**context)

    assert result.accepted is False
    assert result.execution_authorized is False


def test_stale_observation(context):
    context["now"] += timedelta(seconds=31)

    assert not assess_manual_fencing_authority(
        **context
    ).accepted


def test_observation_before_confirmation(context):
    context["evidence"]["observed_at"] = (
        context["now"] - timedelta(seconds=21)
    ).isoformat()

    assert not assess_manual_fencing_authority(
        **context
    ).accepted


def test_legacy_confirmation_rejected(context):
    context.pop("attestation")

    result = assess_manual_fencing_authority(**context)

    assert result.accepted is False
    assert result.reason == "PERSISTENT_ATTESTATION_REQUIRED"


@pytest.mark.parametrize(
    "field,value",
    [
        ("baseline_id", "different"),
        ("confirmed_at", "different"),
        ("authority", "AWS_VERIFIED"),
        ("write_block_confirmed", False),
        ("replacement_prevention_confirmed", False),
        ("alternative_compute_isolated", False),
        ("continued_fencing_confirmed", False),
        ("independently_verified", True),
        ("write_block_confirmed", 1),
        ("continued_fencing_confirmed", None),
    ],
)
def test_invalid_persistent_attestation(
    context, field, value
):
    context["attestation"][field] = value

    result = assess_manual_fencing_authority(**context)

    assert result.accepted is False
    assert result.execution_authorized is False


def test_bound_authority_loader(context, monkeypatch):
    from unittest.mock import Mock
    from app.services import persistent_fencing_interlock
    from app.services import manual_fencing_attestation
    from app.services.manual_fencing_authority import (
        load_bound_manual_fencing_authority,
    )

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "load_administrator_confirmation",
        lambda **kwargs: context["confirmation"],
    )

    monkeypatch.setattr(
        manual_fencing_attestation,
        "load_persistent_fencing_attestation",
        lambda **kwargs: context["attestation"],
    )

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "inspect_persistent_fencing_evidence",
        lambda **kwargs: context["evidence"],
    )

    arguments = {
        "connection": object(),
        "process_lock": Mock(spec=["assert_owned"]),
        "event_id": "test-event",
        "incident_id": "test-incident",
    }

    decision = load_bound_manual_fencing_authority(
        **arguments
    )

    assert decision.accepted is True
    assert decision.independently_verified is False
    assert decision.execution_authorized is False

    monkeypatch.setattr(
        manual_fencing_attestation,
        "load_persistent_fencing_attestation",
        lambda **kwargs: None,
    )

    decision = load_bound_manual_fencing_authority(
        **arguments
    )

    assert decision.accepted is False
    assert decision.reason == "PERSISTENT_ATTESTATION_REQUIRED"


def test_bound_authority_context_change(context, monkeypatch):
    from unittest.mock import Mock
    from app.services import persistent_fencing_interlock
    from app.services import manual_fencing_attestation
    from app.services.manual_fencing_authority import (
        load_bound_manual_fencing_authority,
    )

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "load_administrator_confirmation",
        lambda **kwargs: context["confirmation"],
    )

    monkeypatch.setattr(
        manual_fencing_attestation,
        "load_persistent_fencing_attestation",
        lambda **kwargs: context["attestation"],
    )

    changed = dict(context["evidence"])
    changed["evidence_id"] = "changed-evidence"

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "inspect_persistent_fencing_evidence",
        Mock(side_effect=[
            context["evidence"],
            changed,
        ]),
    )

    decision = load_bound_manual_fencing_authority(
        connection=object(),
        process_lock=Mock(spec=["assert_owned"]),
        event_id="test-event",
        incident_id="test-incident",
    )

    assert decision.accepted is False
    assert decision.reason == "FENCING_CONTEXT_CHANGED"


def test_bound_authority_lock_loss(context, monkeypatch):
    from unittest.mock import Mock
    from app.services import persistent_fencing_interlock
    from app.services import manual_fencing_attestation
    from app.services.manual_fencing_authority import (
        load_bound_manual_fencing_authority,
    )

    lock = Mock(spec=["assert_owned"])
    lock.assert_owned.side_effect = RuntimeError(
        "Process lock lost"
    )

    confirmation_reader = Mock(
        return_value=context["confirmation"]
    )

    attestation_reader = Mock(
        return_value=context["attestation"]
    )

    evidence_reader = Mock(
        return_value=context["evidence"]
    )

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "load_administrator_confirmation",
        confirmation_reader,
    )

    monkeypatch.setattr(
        manual_fencing_attestation,
        "load_persistent_fencing_attestation",
        attestation_reader,
    )

    monkeypatch.setattr(
        persistent_fencing_interlock,
        "inspect_persistent_fencing_evidence",
        evidence_reader,
    )

    decision = load_bound_manual_fencing_authority(
        connection=object(),
        process_lock=lock,
        event_id="test-event",
        incident_id="test-incident",
    )

    assert decision.accepted is False
    assert decision.execution_authorized is False
    assert decision.reason == (
        "BOUND_FENCING_AUTHORITY_UNAVAILABLE"
    )

    lock.assert_owned.assert_called_once()
    confirmation_reader.assert_not_called()
    attestation_reader.assert_not_called()
    evidence_reader.assert_not_called()


@pytest.mark.parametrize("record", [
    "confirmation",
    "evidence",
])
def test_cross_policy_authority_rejected(context, record):
    context[record]["fencing_mode"] = "CNPG_DATABASE"

    result = assess_manual_fencing_authority(**context)

    assert result.accepted is False
    assert result.reason == "FENCING_OBSERVATION_MODE_MISMATCH"


@pytest.mark.parametrize("record", [
    "confirmation",
    "evidence",
])
def test_missing_policy_authority_rejected(context, record):
    del context[record]["fencing_mode"]

    assert not assess_manual_fencing_authority(
        **context
    ).accepted


def test_cnpg_authority(monkeypatch, context):
    monkeypatch.setenv(
        "ELDERBERRY_MANUAL_FENCING_MODE",
        "CNPG_DATABASE",
    )

    for record in ("confirmation", "evidence"):
        context[record]["fencing_mode"] = "CNPG_DATABASE"

    result = assess_manual_fencing_authority(**context)

    assert result.accepted is True
    assert result.independently_verified is False
    assert result.execution_authorized is False
