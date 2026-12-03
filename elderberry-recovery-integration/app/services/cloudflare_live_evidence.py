"""Read-only DNS transition evidence."""

import os

from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
    DNSRecordSnapshot,
)

from app.services.cloudflare_dns_client import (
    CloudflareDNSReadClient,
    expected_snapshot,
    DOMAIN,
    AWS_TARGET,
    ONPREM_TARGET,
)


def observe_live_dns_state(*, request, phase):

    if type(request) is not CloudflareDNSRequest:
        raise ValueError("Invalid DNS request")

    request = CloudflareDNSRequest.model_validate(
        request.model_dump()
    )

    if type(phase) is not str or phase not in {
        "BEFORE_TRANSITION",
        "AFTER_TRANSITION",
    }:
        raise ValueError("Invalid DNS observation phase")

    previous = expected_snapshot(AWS_TARGET)
    desired = expected_snapshot(ONPREM_TARGET)

    if (
        request.zone_name != DOMAIN
        or request.previous_record != previous
        or request.desired_record != desired
    ):
        raise PermissionError("Unexpected DNS transition")

    started_at = datetime.now(timezone.utc)
    started_monotonic = monotonic()

    client = CloudflareDNSReadClient(
        credential=os.environ[
            "ELDERBERRY_CLOUDFLARE_API_TOKEN"
        ]
    )

    observed = client.read_record()

    if type(observed) is not DNSRecordSnapshot:
        raise PermissionError("Invalid DNS observation")

    observed = DNSRecordSnapshot.model_validate(
        observed.model_dump()
    )

    expected = (
        previous
        if phase == "BEFORE_TRANSITION"
        else desired
    )

    if observed != expected:
        raise PermissionError("Unexpected current DNS state")

    checked_at = datetime.now(timezone.utc)

    if not (
        0 <= monotonic() - started_monotonic <= 30
        and 0 <= (
            checked_at - started_at
        ).total_seconds() <= 30
    ):
        raise PermissionError("DNS observation expired")

    return {
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "operation_id": request.operation_id,
        "phase": phase,
        "observed_record": observed,
        "checked_at": checked_at,
        "evidence_reference": (
            "live:cloudflare-state:" + uuid4().hex
        ),
        "dns_zone_identity_confirmed": True,
        "dns_record_identity_confirmed": True,
        "expected_configuration_confirmed": True,
        "desired_destination_confirmed": (
            phase == "AFTER_TRANSITION"
        ),
        "dns_resolution_confirmed": False,
        "origin_identity_confirmed": False,
        "execution_authorized": False,
        "next_stage_authorized": False,
    }
