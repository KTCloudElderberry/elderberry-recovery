"""Bound external service evidence collection."""

from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from app.services.external_service_safety import (
    ExternalServicePostTransitionEvidence,
)

from app.services.downstream_observer_context import (
    observe_with_context,
)

from app.services.downstream_bound_evidence import (
    DownstreamBoundEvidenceProvider,
)


def build_external_evidence_provider(
    *,
    provider_id,
    dns_observer,
    origin_observer,
):
    if (
        type(provider_id) is not str
        or not provider_id.strip()
        or provider_id != provider_id.strip()
        or provider_id.startswith("internal:")
    ):
        raise ValueError("Invalid provider identity")

    if not callable(dns_observer):
        raise TypeError("DNS observer required")

    if not callable(origin_observer):
        raise TypeError("Origin observer required")

    def collect(
        *,
        request,
        connection,
        process_lock,
        postgres_evidence,
    ):
        started = monotonic()
        started_at = datetime.now(timezone.utc)

        process_lock.assert_owned()

        dns = dns_observer(
            request=request,
            connection=connection,
            process_lock=process_lock,
        )

        origin = observe_with_context(
            observer=origin_observer,
            request=request,
            connection=connection,
            process_lock=process_lock,
            postgres_evidence=postgres_evidence,
        )

        for evidence in (dns, origin):
            if type(evidence) is not dict:
                raise PermissionError(
                    "Invalid external observation"
                )

            for field in (
                "event_id",
                "incident_id",
                "operation_id",
            ):
                if evidence.get(field) != getattr(
                    request, field
                ):
                    raise PermissionError(
                        "External observation identity mismatch"
                    )

            if evidence.get(
                "execution_authorized"
            ) is not False:
                raise PermissionError(
                    "Unexpected execution authorization"
                )

        if dns.get("dns_operation_id") != request.dns_operation_id:
            raise PermissionError("DNS predecessor mismatch")

        for field in (
            "dns_record_identity_confirmed",
            "dns_configuration_confirmed",
        ):
            if dns.get(field) is not True:
                raise PermissionError(
                    "DNS evidence missing: " + field
                )

        health_only = request.target.service_health_only

        required = (
            "recovery_site_ready",
            "operator_state_confirmed",
            "database_writable_confirmed",
            "recovery_ingress_ready",
        )

        for field in required:
            if origin.get(field) is not True:
                raise PermissionError(
                    "Service evidence missing: " + field
                )

        if (
            origin.get("observed_recovery_site_id")
            != request.target.expected_recovery_site_id
        ):
            raise PermissionError("Recovery site mismatch")

        if health_only:
            if origin.get("service_health_confirmed") is not True:
                raise PermissionError("Service health unconfirmed")

            for field in (
                "expected_origin_confirmed",
                "origin_identity_proven",
                "origin_freshness_proven",
            ):
                if origin.get(field) is not False:
                    raise PermissionError(
                        "Unexpected origin proof"
                    )

            if origin.get("observed_origin_id") is not None:
                raise PermissionError("Unexpected origin identity")

        else:
            for field in (
                "expected_origin_confirmed",
                "origin_identity_proven",
                "origin_freshness_proven",
            ):
                if origin.get(field) is not True:
                    raise PermissionError(
                        "Origin evidence missing: " + field
                    )

            if (
                origin.get("observed_origin_id")
                != request.target.expected_origin_id
            ):
                raise PermissionError("Origin identity mismatch")

        checked_at = datetime.now(timezone.utc)

        for evidence in (
            postgres_evidence,
            dns,
            origin,
        ):
            timestamp = evidence.get("checked_at")

            if (
                not isinstance(timestamp, datetime)
                or timestamp.utcoffset() is None
                or not 0 <= (
                    checked_at - timestamp
                ).total_seconds() <= 30
            ):
                raise PermissionError(
                    "External observation expired"
                )

        for evidence in (dns, origin):
            if evidence["checked_at"] < started_at:
                raise PermissionError(
                    "Historical external observation"
                )

        if not 0 <= monotonic() - started <= 30:
            raise PermissionError(
                "External collection expired"
            )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError(
                "Unexpected transaction"
            )

        return ExternalServicePostTransitionEvidence(
            request=request,
            provider=provider_id,
            checked_at=checked_at,
            evidence_reference=(
                "live:downstream-external:" + uuid4().hex
            ),
            observed_record=dns["observed_record"],
            observed_recovery_site_id=origin[
                "observed_recovery_site_id"
            ],
            observed_origin_id=origin[
                "observed_origin_id"
            ],
            recovery_site_ready=origin[
                "recovery_site_ready"
            ],
            persistent_fencing_confirmed=False,
            primary_role_confirmed=postgres_evidence[
                "primary_role_confirmed"
            ],
            operator_state_confirmed=origin[
                "operator_state_confirmed"
            ],
            database_identity_confirmed=postgres_evidence[
                "database_identity_confirmed"
            ],
            database_writable_confirmed=origin[
                "database_writable_confirmed"
            ],
            recovery_ingress_ready=origin[
                "recovery_ingress_ready"
            ],
            dns_record_identity_confirmed=dns[
                "dns_record_identity_confirmed"
            ],
            dns_configuration_confirmed=dns[
                "dns_configuration_confirmed"
            ],
            expected_origin_confirmed=origin[
                "expected_origin_confirmed"
            ],
            service_health_confirmed=(
                health_only
                and origin.get("service_health_confirmed") is True
            ),
        )

    return DownstreamBoundEvidenceProvider(
        collector=collect,
    )
