"""Fail-closed boundary for live stage observations."""

from dataclasses import dataclass
from datetime import datetime, timezone

from app.services.postgres_write_safety import (
    PostgresPostPromotionEvidence,
)
from app.services.cloudflare_dns_safety import (
    CloudflarePreTransitionEvidence,
)
from app.services.external_service_safety import (
    ExternalServicePostTransitionEvidence,
)


@dataclass(frozen=True)
class LiveEvidenceProvider:
    collector: object
    evidence_type: type
    provider_id: str

    def __post_init__(self):
        if not callable(self.collector):
            raise TypeError("Live collector required")

        if self.evidence_type not in (
            PostgresPostPromotionEvidence,
            CloudflarePreTransitionEvidence,
            ExternalServicePostTransitionEvidence,
        ):
            raise TypeError("Unsupported evidence type")

        if (
            type(self.provider_id) is not str
            or not self.provider_id.strip()
            or self.provider_id != self.provider_id.strip()
        ):
            raise ValueError("Invalid evidence provider identity")

    def __call__(self, request):
        started = datetime.now(timezone.utc)

        evidence = self.collector(request)

        finished = datetime.now(timezone.utc)

        if type(evidence) is not self.evidence_type:
            raise PermissionError("LIVE_EVIDENCE_UNAVAILABLE")

        if evidence.request != request:
            raise PermissionError("LIVE_EVIDENCE_REQUEST_MISMATCH")

        if evidence.provider != self.provider_id:
            raise PermissionError("LIVE_EVIDENCE_PROVIDER_MISMATCH")

        checked = evidence.checked_at

        if (
            not isinstance(checked, datetime)
            or checked.tzinfo is None
            or checked.utcoffset() is None
            or not started <= checked <= finished
        ):
            raise PermissionError("LIVE_EVIDENCE_TIMESTAMP_INVALID")

        reference = evidence.evidence_reference

        if (
            type(reference) is not str
            or not reference.strip()
            or reference != reference.strip()
        ):
            raise PermissionError("LIVE_EVIDENCE_REFERENCE_MISSING")

        return evidence


def build_live_evidence_providers(
    *,
    runtime_config,
    write_collector,
    dns_collector,
    external_collector,
):
    external = runtime_config.external_safety_config
    dns = external.dns_config
    write = dns.write_config

    return {
        "write_evidence_provider": LiveEvidenceProvider(
            collector=write_collector,
            evidence_type=PostgresPostPromotionEvidence,
            provider_id=write.observation_provider,
        ),
        "dns_evidence_provider": LiveEvidenceProvider(
            collector=dns_collector,
            evidence_type=CloudflarePreTransitionEvidence,
            provider_id=dns.observation_provider,
        ),
        "external_evidence_provider": LiveEvidenceProvider(
            collector=external_collector,
            evidence_type=ExternalServicePostTransitionEvidence,
            provider_id=external.observation_provider,
        ),
    }
