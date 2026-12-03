"""Fail-closed HTTPS observation result adapter.

Preparation only. This module does not dispatch HTTP
requests, issue execution eligibility, finalize recovery,
or release execution locks.
"""

from app.models.external_service_verification import (
    ExternalServiceProbeResult,
    ExternalServiceVerificationRequest,
)

from app.services.external_service_https_backend import (
    HTTPSServiceObservation,
    assess_service_observation,
    TARGETS,
    STATUS_PATH,
)


def build_incomplete_probe_result(
    *,
    request: ExternalServiceVerificationRequest,
    probe_id: str,
    provider: str,
    observation: HTTPSServiceObservation,
) -> ExternalServiceProbeResult:

    """Convert an observation without inventing evidence."""

    if type(request) is not ExternalServiceVerificationRequest:
        raise ValueError("Invalid verification request")

    if type(observation) is not HTTPSServiceObservation:
        raise ValueError("Invalid observation")

    if request.target.hostname != TARGETS["PUBLIC"]:
        raise ValueError("Unexpected verification hostname")

    if request.target.health_path != STATUS_PATH:
        raise ValueError("Unexpected verification endpoint")

    if request.target.expected_http_status != 200:
        raise ValueError("Unexpected expected HTTP status")

    if request.target.expected_recovery_site_id != "onprem":
        raise ValueError("Unexpected recovery site")

    if observation.target != "PUBLIC":
        raise ValueError("PUBLIC observation required")

    if observation.hostname != TARGETS["PUBLIC"]:
        raise ValueError("Observation hostname mismatch")

    assessment = assess_service_observation(
        observation,
        phase="RECOVERY",
        expected_target="PUBLIC",
    )

    site = observation.observed_site

    if type(site) is not str or site not in {
        "aws",
        "onprem",
    }:
        site = None

    status = observation.http_status

    if (
        type(status) is not int
        or not 100 <= status <= 599
    ):
        status = None

    result = ExternalServiceProbeResult(
        request=request,
        probe_id=probe_id,
        provider=provider,
        started_at=observation.started_at,
        checked_at=observation.checked_at,

        dns_resolution_confirmed=False,
        recovery_ingress_confirmed=False,

        tls_certificate_confirmed=(
            observation.tls_verified is True
        ),

        tls_hostname_confirmed=(
            observation.tls_verified is True
        ),

        application_health_confirmed=(
            assessment.accepted is True
        ),

        origin_identity_confirmed=False,
        fresh_response_confirmed=False,

        redirect_free_confirmed=(
            observation.redirect_free is True
        ),

        http_status=status,
        observed_recovery_site_id=site,
        observed_origin_id=None,
        evidence_reference=None,

        reason=(
            "REQUIRED_ORIGIN_AND_ROUTE_EVIDENCE_MISSING"
            if assessment.accepted is True
            else assessment.reason
        ),
    )

    if result.successful:
        raise RuntimeError(
            "Incomplete evidence cannot authorize success"
        )

    return result
