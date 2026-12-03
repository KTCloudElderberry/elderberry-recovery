from dataclasses import fields
from datetime import datetime, timedelta, timezone

import pytest

from app.services.recovery_live_evidence_provider import (
    LiveEvidenceProvider,
    PostgresPostPromotionEvidence,
    CloudflarePreTransitionEvidence,
    ExternalServicePostTransitionEvidence,
)


@pytest.fixture(params=[
    PostgresPostPromotionEvidence,
    CloudflarePreTransitionEvidence,
    ExternalServicePostTransitionEvidence,
])
def evidence_type(request):
    return request.param


@pytest.mark.parametrize("mode", [
    "valid",
    "wrong_request",
    "wrong_provider",
    "stale",
    "future",
    "naive",
    "missing_reference",
])
def test_evidence_contract(evidence_type, mode):
    request = object()
    returned = []

    def collect(received):
        assert received is request

        values = {
            field.name: False
            for field in fields(evidence_type)
        }

        values.update(
            request=request,
            provider="isolated-test",
            checked_at=datetime.now(timezone.utc),
            evidence_reference="synthetic:contract-test",
        )

        if mode == "wrong_request":
            values["request"] = object()
        elif mode == "wrong_provider":
            values["provider"] = "unexpected"
        elif mode == "stale":
            values["checked_at"] -= timedelta(minutes=1)
        elif mode == "future":
            values["checked_at"] += timedelta(minutes=1)
        elif mode == "naive":
            values["checked_at"] = (
                values["checked_at"].replace(tzinfo=None)
            )
        elif mode == "missing_reference":
            values["evidence_reference"] = ""

        evidence = evidence_type(**values)
        returned.append(evidence)
        return evidence

    provider = LiveEvidenceProvider(
        collector=collect,
        evidence_type=evidence_type,
        provider_id="isolated-test",
    )

    if mode == "valid":
        assert provider(request) is returned[0]

        # Contract validation must never turn an
        # unsuccessful observation into success.
        assert returned[0].persistent_fencing_confirmed is False
    else:
        with pytest.raises(PermissionError):
            provider(request)
