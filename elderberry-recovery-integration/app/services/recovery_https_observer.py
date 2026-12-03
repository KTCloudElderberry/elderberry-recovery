"""Read-only recovery HTTPS observations."""

from app.services.external_service_https_backend import (
    ExternalServiceHTTPSBackend,
    assess_service_observation,
)


def observe_recovery_https(
    *,
    request,
    backend=None,
    target="ONPREM",
):
    if type(target) is not str or target not in (
        "ONPREM", "PUBLIC",
    ):
        raise ValueError("Invalid recovery HTTPS target")

    if backend is None:
        backend = ExternalServiceHTTPSBackend()

    observation = backend.observe(target=target)

    assessment = assess_service_observation(
        observation,
        phase="RECOVERY",
        expected_target=target,
    )

    if assessment.accepted is not True:
        raise PermissionError(
            "Recovery HTTPS observation rejected"
        )

    if (
        observation.response_valid is not True
        or observation.cache_bypass_observed is not True
        or observation.observed_site != "onprem"
        or observation.observed_db_role != "primary"
    ):
        raise PermissionError(
            "Recovery HTTPS state mismatch"
        )

    return {
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "operation_id": request.operation_id,
        "checked_at": observation.checked_at,
        "observed_target": observation.target,
        "observed_hostname": observation.hostname,
        "tls_verified": observation.tls_verified,
        "observed_site": observation.observed_site,
        "observed_db_role": observation.observed_db_role,
        "https_response_confirmed": True,
        "cache_bypass_confirmed": True,
        "reported_primary_confirmed": True,
        "origin_identity_proven": False,
        "origin_freshness_proven": False,
        "execution_authorized": False,
        "next_stage_authorized": False,
    }


def observe_recovery_ingress_https(*, request, backend=None):
    return observe_recovery_https(
        request=request,
        backend=backend,
        target="ONPREM",
    )


def observe_recovery_public_https(*, request, backend=None):
    return observe_recovery_https(
        request=request,
        backend=backend,
        target="PUBLIC",
    )
