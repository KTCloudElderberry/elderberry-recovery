"""Fail-closed authorized observation boundary.

Live dispatch remains unavailable until the required
route, origin, freshness and deadline controls exist.
"""

from dataclasses import dataclass

from app.core.external_service_probe_authorization import (
    ExternalServiceProbeAuthorization,
)

from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)

from app.services.external_service_https_backend import (
    TARGETS,
    STATUS_PATH,
)


@dataclass(frozen=True)
class AuthorizedObservationDecision:

    reason: str

    @property
    def dispatch_authorized(self):
        return False

    @property
    def journal_recording_authorized(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


class ExternalServiceAuthorizedObservation:

    """Preparation boundary for authorized observations."""

    def __init__(
        self,
        *,
        authorization: ExternalServiceProbeAuthorization,
        request: ExternalServiceVerificationRequest,
    ):

        if type(authorization) is not (
            ExternalServiceProbeAuthorization
        ):
            raise ValueError(
                "Invalid authorization session"
            )

        if type(request) is not (
            ExternalServiceVerificationRequest
        ):
            raise ValueError(
                "Invalid verification request"
            )

        if authorization._request != request:
            raise ValueError(
                "Authorization request mismatch"
            )

        if request.target.hostname != TARGETS["PUBLIC"]:
            raise ValueError(
                "Unexpected verification hostname"
            )

        if request.target.health_path != STATUS_PATH:
            raise ValueError(
                "Unexpected verification endpoint"
            )

        if request.target.expected_recovery_site_id != "onprem":
            raise ValueError(
                "Unexpected recovery site"
            )

        if request.target.expected_http_status != 200:
            raise ValueError(
                "Unexpected expected HTTP status"
            )

        self._authorization = authorization
        self._request = request

    def execute(self):

        """Do not consume eligibility while dispatch is blocked."""

        return AuthorizedObservationDecision(
            reason="REQUIRED_EXECUTION_CONTROLS_UNAVAILABLE"
        )
