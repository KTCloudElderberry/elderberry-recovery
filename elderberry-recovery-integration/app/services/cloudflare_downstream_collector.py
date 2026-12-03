"""Read-only downstream DNS safety evidence collector."""

from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from app.models.cloudflare_dns import CloudflareDNSRequest

from app.services.cloudflare_dns_safety import (
    CloudflarePreTransitionEvidence,
)

from app.services.cloudflare_live_evidence import (
    observe_live_dns_state,
)

from app.services.downstream_observer_context import (
    observe_with_context,
)

from app.services.downstream_bound_evidence import (
    DownstreamBoundEvidenceProvider,
)


def build_dns_evidence_provider(
    *,
    provider_id,
    recovery_ingress_observer,
):
    if (
        type(provider_id) is not str
        or not provider_id.strip()
        or provider_id.startswith("internal:")
    ):
        raise ValueError("Invalid provider identity")

    if not callable(recovery_ingress_observer):
        raise TypeError("Recovery ingress observer required")

    def collect(
        *,
        request,
        connection,
        process_lock,
        postgres_evidence,
    ):
        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        started = monotonic()
        started_at = datetime.now(timezone.utc)

        process_lock.assert_owned()

        dns = observe_live_dns_state(
            request=request,
            phase="BEFORE_TRANSITION",
        )

        if (
            dns.get("event_id") != request.event_id
            or dns.get("incident_id") != request.incident_id
            or dns.get("operation_id") != request.operation_id
            or dns.get("phase") != "BEFORE_TRANSITION"
            or dns.get("observed_record") != request.previous_record
            or dns.get("dns_zone_identity_confirmed") is not True
            or dns.get("dns_record_identity_confirmed") is not True
            or dns.get("expected_configuration_confirmed") is not True
            or dns.get("execution_authorized") is not False
        ):
            raise PermissionError("DNS observation rejected")

        ingress = observe_with_context(
            observer=recovery_ingress_observer,
            request=request,
            connection=connection,
            process_lock=process_lock,
            postgres_evidence=postgres_evidence,
        )

        if type(ingress) is not dict:
            raise PermissionError("Ingress evidence unavailable")

        if (
            ingress.get("event_id") != request.event_id
            or ingress.get("incident_id") != request.incident_id
            or ingress.get("operation_id") != request.operation_id
            or ingress.get("observed_destination")
                != request.desired_record.content
            or ingress.get("execution_authorized") is not False
        ):
            raise PermissionError("Ingress identity mismatch")

        required = (
            "recovery_site_ready",
            "operator_state_confirmed",
            "database_writable_confirmed",
            "recovery_ingress_ready",
            "desired_destination_confirmed",
        )

        for field in required:
            if ingress.get(field) is not True:
                raise PermissionError(
                    "Missing recovery evidence: " + field
                )

        checked_at = datetime.now(timezone.utc)

        for evidence in (postgres_evidence, dns, ingress):
            timestamp = evidence.get("checked_at")

            if (
                not isinstance(timestamp, datetime)
                or timestamp.utcoffset() is None
                or not 0 <= (
                    checked_at - timestamp
                ).total_seconds() <= 30
            ):
                raise PermissionError("Stale observation")

        for evidence in (dns, ingress):
            if evidence["checked_at"] < started_at:
                raise PermissionError("Historical observation")

        if not 0 <= monotonic() - started <= 30:
            raise PermissionError("DNS evidence expired")

        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Unexpected transaction")

        return CloudflarePreTransitionEvidence(
            request=request,
            provider=provider_id,
            checked_at=checked_at,
            evidence_reference=(
                "live:downstream-dns:" + uuid4().hex
            ),
            observed_record=dns["observed_record"],
            recovery_site_ready=ingress["recovery_site_ready"],
            persistent_fencing_confirmed=False,
            primary_role_confirmed=postgres_evidence[
                "primary_role_confirmed"
            ],
            operator_state_confirmed=ingress[
                "operator_state_confirmed"
            ],
            database_identity_confirmed=postgres_evidence[
                "database_identity_confirmed"
            ],
            database_writable_confirmed=ingress[
                "database_writable_confirmed"
            ],
            recovery_ingress_ready=ingress[
                "recovery_ingress_ready"
            ],
            dns_zone_identity_confirmed=dns[
                "dns_zone_identity_confirmed"
            ],
            dns_record_identity_confirmed=dns[
                "dns_record_identity_confirmed"
            ],
            desired_destination_confirmed=ingress[
                "desired_destination_confirmed"
            ],
        )

    return DownstreamBoundEvidenceProvider(
        collector=collect,
    )
