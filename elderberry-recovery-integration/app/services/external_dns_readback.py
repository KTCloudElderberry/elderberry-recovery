"""Read-only DNS evidence for external service verification."""

from datetime import datetime, timezone
from time import monotonic

from app.models.cloudflare_dns import CloudflareDNSRequest

from app.services.downstream_journal_context import (
    load_downstream_journal_context,
)

from app.services.cloudflare_live_evidence import (
    observe_live_dns_state,
)


def observe_external_dns(
    *,
    request,
    connection,
    process_lock,
):
    started = monotonic()
    started_at = datetime.now(timezone.utc)

    def load_context():
        return load_downstream_journal_context(
            connection=connection,
            process_lock=process_lock,
            request=request,
        )

    context = load_context()

    evidence = context["durable_predecessor_evidence"]

    if len(evidence) != 4:
        raise PermissionError(
            "Incomplete external predecessor chain"
        )

    dns_evidence = evidence[3]
    dns_request = dns_evidence.request

    if type(dns_request) is not CloudflareDNSRequest:
        raise PermissionError("Invalid durable DNS request")

    if (
        dns_request.event_id != request.event_id
        or dns_request.incident_id != request.incident_id
        or dns_request.operation_id != request.dns_operation_id
        or dns_request.write_operation_id
            != request.write_operation_id
        or dns_evidence.observation.status.value != "VERIFIED"
    ):
        raise PermissionError("Durable DNS evidence mismatch")

    process_lock.assert_owned()

    observed = observe_live_dns_state(
        request=dns_request,
        phase="AFTER_TRANSITION",
    )

    if type(observed) is not dict:
        raise PermissionError("Invalid DNS observation")

    if (
        observed.get("event_id") != dns_request.event_id
        or observed.get("incident_id") != dns_request.incident_id
        or observed.get("operation_id") != dns_request.operation_id
        or observed.get("phase") != "AFTER_TRANSITION"
        or observed.get("observed_record")
            != dns_request.desired_record
        or observed.get("execution_authorized") is not False
        or observed.get("next_stage_authorized") is not False
    ):
        raise PermissionError("Live DNS observation mismatch")

    for field in (
        "dns_zone_identity_confirmed",
        "dns_record_identity_confirmed",
        "expected_configuration_confirmed",
        "desired_destination_confirmed",
    ):
        if observed.get(field) is not True:
            raise PermissionError(
                "Missing DNS evidence: " + field
            )

    checked_at = observed.get("checked_at")

    if (
        not isinstance(checked_at, datetime)
        or checked_at.utcoffset() is None
        or checked_at < started_at
        or not 0 <= (
            datetime.now(timezone.utc) - checked_at
        ).total_seconds() <= 30
    ):
        raise PermissionError("DNS observation expired")

    if load_context() != context:
        raise PermissionError("Recovery journal changed")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Unexpected transaction")

    if not 0 <= monotonic() - started <= 30:
        raise PermissionError("DNS readback expired")

    return {
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "operation_id": request.operation_id,
        "dns_operation_id": dns_request.operation_id,
        "observed_record": observed["observed_record"],
        "checked_at": checked_at,
        "dns_record_identity_confirmed": True,
        "dns_configuration_confirmed": True,
        "dns_resolution_confirmed": False,
        "origin_identity_confirmed": False,
        "execution_authorized": False,
        "next_stage_authorized": False,
    }
