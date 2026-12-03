"""Validation tests for safety evidence metadata."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from app.models.trusted_safety import (
    SafetyCheckStatus,
    TrustedSafetyEvidence,
)


def make_evidence():
    check = {
        "status": "PASS",
        "provider": "test-provider",
        "checked_at": datetime.now(timezone.utc),
        "reason": "Test observation",
    }

    return {
        "incident_id": "test-incident",
        "recovery_site": check.copy(),
        "primary_fencing": check.copy(),
        "replication": check.copy(),
        "standby_readiness": check.copy(),
        "collected_at": datetime.now(timezone.utc),
    }


def test_valid_evidence_is_metadata_only():
    evidence = TrustedSafetyEvidence.model_validate(make_evidence())

    assert evidence.recovery_site.status == SafetyCheckStatus.PASS
    assert not hasattr(evidence, "trusted")


@pytest.mark.parametrize(
    "field",
    [
        "recovery_site",
        "primary_fencing",
        "replication",
        "standby_readiness",
    ],
)
def test_missing_required_check_rejected(field):
    payload = make_evidence()
    del payload[field]

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)


def test_invalid_status_rejected():
    payload = make_evidence()
    payload["replication"]["status"] = "INVALID"

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)


def test_empty_provider_rejected():
    payload = make_evidence()
    payload["primary_fencing"]["provider"] = ""

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)


def test_caller_supplied_trusted_flag_rejected():
    payload = make_evidence()
    payload["trusted"] = True

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)


def test_nested_trusted_flag_rejected():
    payload = make_evidence()
    payload["recovery_site"]["trusted"] = True

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)


def test_invalid_timestamp_rejected():
    payload = make_evidence()
    payload["collected_at"] = "not-a-date"

    with pytest.raises(ValidationError):
        TrustedSafetyEvidence.model_validate(payload)
