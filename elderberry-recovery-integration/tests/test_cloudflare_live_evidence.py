from unittest.mock import Mock

import pytest

from app.services import cloudflare_live_evidence as module

from app.services.cloudflare_dns_client import (
    expected_snapshot,
    AWS_TARGET,
    ONPREM_TARGET,
    DOMAIN,
)


@pytest.fixture
def context(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_CLOUDFLARE_API_TOKEN",
        "synthetic-test-token-not-a-secret",
    )

    client = Mock()

    monkeypatch.setattr(
        module,
        "CloudflareDNSReadClient",
        Mock(return_value=client),
    )

    return client


def test_expected_snapshots():
    previous = expected_snapshot(AWS_TARGET)
    desired = expected_snapshot(ONPREM_TARGET)

    assert previous.zone_id == desired.zone_id
    assert previous.record_id == desired.record_id
    assert previous.name == desired.name == DOMAIN
    assert previous.content != desired.content


def test_invalid_request(context):
    with pytest.raises(ValueError):
        module.observe_live_dns_state(
            request=None,
            phase="BEFORE_TRANSITION",
        )

    context.read_record.assert_not_called()


from datetime import datetime, timezone
from uuid import uuid4

from app.models.cloudflare_dns import CloudflareDNSRequest


@pytest.fixture
def dns_request():
    return CloudflareDNSRequest(
        event_id=str(uuid4()),
        incident_id=str(uuid4()),
        operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        promotion_operation_id=str(uuid4()),
        write_operation_id=str(uuid4()),
        zone_name=DOMAIN,
        previous_record=expected_snapshot(AWS_TARGET),
        desired_record=expected_snapshot(ONPREM_TARGET),
        requested_at=datetime.now(timezone.utc),
    )


@pytest.mark.parametrize("phase,target", [
    ("BEFORE_TRANSITION", AWS_TARGET),
    ("AFTER_TRANSITION", ONPREM_TARGET),
])
def test_live_dns_state(context, dns_request, phase, target):
    context.read_record.return_value = expected_snapshot(target)

    result = module.observe_live_dns_state(
        request=dns_request,
        phase=phase,
    )

    assert result["event_id"] == dns_request.event_id
    assert result["incident_id"] == dns_request.incident_id
    assert result["operation_id"] == dns_request.operation_id
    assert result["observed_record"] == expected_snapshot(target)
    assert result["dns_zone_identity_confirmed"] is True
    assert result["dns_record_identity_confirmed"] is True
    assert result["expected_configuration_confirmed"] is True

    assert result["desired_destination_confirmed"] is (
        phase == "AFTER_TRANSITION"
    )

    for key in (
        "dns_resolution_confirmed",
        "origin_identity_confirmed",
        "execution_authorized",
        "next_stage_authorized",
    ):
        assert result[key] is False

    context.read_record.assert_called_once_with()


@pytest.mark.parametrize("phase,target", [
    ("BEFORE_TRANSITION", ONPREM_TARGET),
    ("AFTER_TRANSITION", AWS_TARGET),
])
def test_wrong_destination(context, dns_request, phase, target):
    context.read_record.return_value = expected_snapshot(target)

    with pytest.raises(PermissionError):
        module.observe_live_dns_state(
            request=dns_request,
            phase=phase,
        )


@pytest.mark.parametrize("phase", [
    None,
    "",
    "UNKNOWN",
    "ROLLBACK",
])
def test_invalid_phase(context, dns_request, phase):
    with pytest.raises(ValueError):
        module.observe_live_dns_state(
            request=dns_request,
            phase=phase,
        )

    context.read_record.assert_not_called()


def test_dns_read_failure(context, dns_request):
    context.read_record.side_effect = TimeoutError(
        "Synthetic DNS API timeout"
    )

    with pytest.raises(TimeoutError):
        module.observe_live_dns_state(
            request=dns_request,
            phase="BEFORE_TRANSITION",
        )


@pytest.mark.parametrize("value", [
    None,
    {},
    "invalid",
])
def test_invalid_readback(context, dns_request, value):
    context.read_record.return_value = value

    with pytest.raises(PermissionError):
        module.observe_live_dns_state(
            request=dns_request,
            phase="BEFORE_TRANSITION",
        )
