"""Internal safety evidence collection interface.

This module collects observations only.
It does not authorize or execute infrastructure recovery.
"""

from collections.abc import Callable
from datetime import datetime, timezone

from app.models.trusted_safety import (
    SafetyCheckEvidence,
    SafetyCheckStatus,
    TrustedSafetyEvidence,
)


EvidenceCollector = Callable[
    [str],
    SafetyCheckEvidence,
]


class TrustedInfrastructureProvider:
    """Collect evidence from internal collector dependencies."""

    def __init__(
        self,
        *,
        recovery_site: EvidenceCollector | None = None,
        primary_fencing: EvidenceCollector | None = None,
        replication: EvidenceCollector | None = None,
        standby_readiness: EvidenceCollector | None = None,
    ):
        self._collectors = {
            "recovery_site": recovery_site,
            "primary_fencing": primary_fencing,
            "replication": replication,
            "standby_readiness": standby_readiness,
        }

    @staticmethod
    def _unknown(
        name: str,
        reason: str,
    ) -> SafetyCheckEvidence:
        return SafetyCheckEvidence(
            status=SafetyCheckStatus.UNKNOWN,
            provider=f"internal:{name}",
            checked_at=datetime.now(timezone.utc),
            reason=reason,
        )

    def _collect(
        self,
        name: str,
        incident_id: str,
    ) -> SafetyCheckEvidence:
        collector = self._collectors[name]

        if collector is None:
            return self._unknown(
                name,
                "Internal collector is not configured",
            )

        try:
            result = collector(incident_id)

            if not isinstance(
                result,
                SafetyCheckEvidence,
            ):
                return self._unknown(
                    name,
                    "Invalid collector result",
                )

            return SafetyCheckEvidence.model_validate(
                result.model_dump()
            )

        except Exception:
            return self._unknown(
                name,
                "Infrastructure evidence collection failed",
            )

    def collect(
        self,
        incident_id: str,
    ) -> TrustedSafetyEvidence:
        if (
            not isinstance(incident_id, str)
            or not incident_id.strip()
            or len(incident_id) > 128
        ):
            raise ValueError("Invalid incident identifier")

        checks = {
            name: self._collect(name, incident_id)
            for name in self._collectors
        }

        return TrustedSafetyEvidence(
            incident_id=incident_id,
            recovery_site=checks["recovery_site"],
            primary_fencing=checks["primary_fencing"],
            replication=checks["replication"],
            standby_readiness=checks["standby_readiness"],
            collected_at=datetime.now(timezone.utc),
        )
