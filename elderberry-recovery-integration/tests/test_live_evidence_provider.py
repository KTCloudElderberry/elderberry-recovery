import pytest

from test_recovery_live_gate_factory import config
from test_recovery_runtime_verifier_factory import (
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from app.services.recovery_live_evidence_provider import (
    LiveEvidenceProvider,
    build_live_evidence_providers,
    PostgresPostPromotionEvidence,
)


def unavailable(request):
    return None


def test_missing_evidence_blocked():
    provider = LiveEvidenceProvider(
        collector=unavailable,
        evidence_type=PostgresPostPromotionEvidence,
        provider_id="isolated-test",
    )

    with pytest.raises(
        PermissionError,
        match="LIVE_EVIDENCE_UNAVAILABLE",
    ):
        provider(object())


def test_missing_collector_blocked():
    with pytest.raises(TypeError):
        LiveEvidenceProvider(
            collector=None,
            evidence_type=PostgresPostPromotionEvidence,
            provider_id="isolated-test",
        )


def test_provider_assembly(config):
    providers = build_live_evidence_providers(
        runtime_config=config,
        write_collector=unavailable,
        dns_collector=unavailable,
        external_collector=unavailable,
    )

    assert len(providers) == 3

    for provider in providers.values():
        assert type(provider) is LiveEvidenceProvider

        with pytest.raises(PermissionError):
            provider(object())


def test_no_collection_during_assembly(config):
    def forbidden(request):
        raise AssertionError("Unexpected collection")

    build_live_evidence_providers(
        runtime_config=config,
        write_collector=forbidden,
        dns_collector=forbidden,
        external_collector=forbidden,
    )
