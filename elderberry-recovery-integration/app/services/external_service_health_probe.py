"""Operational HTTPS service-health probe."""

from datetime import datetime, timezone
from uuid import uuid4

from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
    ExternalServiceProbeResult,
)
from app.services.external_service_deadline import (
    DeadlineServiceObserver,
)
from app.services.external_service_https_backend import (
    assess_service_observation,
    TARGETS,
    STATUS_PATH,
)
from app.services.external_service_observation_adapter import (
    build_incomplete_probe_result,
)


class ExternalServiceHealthProbe:

    def __init__(self, *, provider_id):
        if (
            type(provider_id) is not str
            or not provider_id.strip()
            or provider_id.startswith("internal:")
        ):
            raise ValueError("Invalid probe provider")

        self._provider_id = provider_id

    def probe(self, *, request, probe_id):
        if type(request) is not ExternalServiceVerificationRequest:
            raise PermissionError("Invalid service request")

        if (
            not request.target.service_health_only
            or request.target.hostname != TARGETS["PUBLIC"]
            or request.target.health_path != STATUS_PATH
            or request.target.expected_recovery_site_id != "onprem"
            or request.target.expected_http_status != 200
        ):
            raise PermissionError("Service-health policy required")

        started_at = datetime.now(timezone.utc)

        observer = DeadlineServiceObserver()

        def observe(target):
            result = observer.observe(target=target)

            if result.completed is not True:
                raise PermissionError(
                    "HTTPS observation incomplete"
                )

            observation = result.observation

            assessment = assess_service_observation(
                observation,
                phase="RECOVERY",
                expected_target=target,
            )

            if assessment.accepted is not True:
                raise PermissionError(
                    "HTTPS service state rejected"
                )

            if (
                observation.target != target
                or observation.hostname != TARGETS[target]
                or observation.tls_verified is not True
                or observation.redirect_free is not True
                or observation.response_valid is not True
                or observation.observed_site != "onprem"
                or observation.observed_db_role != "primary"
                or observation.http_status != 200
                or observation.started_at < started_at
            ):
                raise PermissionError(
                    "Service-health evidence rejected"
                )

            return observation

        onprem = observe("ONPREM")
        public = observe("PUBLIC")

        checked_at = datetime.now(timezone.utc)

        if not (
            request.requested_at
            <= started_at
            <= onprem.started_at
            <= onprem.checked_at
            <= public.started_at
            <= public.checked_at
            <= checked_at
        ):
            raise PermissionError("Observation chronology mismatch")

        if not 0 <= (
            checked_at - started_at
        ).total_seconds() <= 15:
            raise PermissionError("Service probe expired")

        incomplete = build_incomplete_probe_result(
            request=request,
            probe_id=probe_id,
            provider=self._provider_id,
            observation=public,
        )

        data = incomplete.model_dump()

        data.update({
            "started_at": started_at,
            "checked_at": checked_at,
            "dns_resolution_confirmed": True,
            "recovery_ingress_confirmed": True,
            "origin_identity_confirmed": False,
            "fresh_response_confirmed": False,
            "observed_origin_id": None,
            "evidence_reference": (
                "service-health:" + uuid4().hex
            ),
            "reason": (
                "SERVICE_HEALTH_CACHE_BYPASS_CONFIRMED"
            ),
        })

        result = ExternalServiceProbeResult.model_validate(data)

        if result.successful is not True:
            raise PermissionError("Service-health probe rejected")

        return result
