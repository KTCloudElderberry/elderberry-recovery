"""Construct runtime safety gates from trusted configuration."""

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyGate,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyGate,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyGate,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyGate,
)
from app.services.recovery_bound_runtime import (
    BoundRuntimeProvider,
)


def build_live_gate_dependencies(*, runtime_config):
    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    external = runtime_config.external_safety_config
    dns = external.dns_config
    write = dns.write_config
    promotion = write.promotion_config

    return {
        "configured_fencing_target_id":
            promotion.primary_target_id,
        "promotion_gate":
            CNPGPromotionSafetyGate(config=promotion),
        "write_gate":
            PostgresWriteSafetyGate(config=write),
        "dns_gate":
            CloudflareDNSSafetyGate(config=dns),
        "external_gate":
            ExternalServiceSafetyGate(config=external),
    }


def build_bound_live_runtime(
    *,
    runtime_config,
    provider,
    write_evidence_provider,
    dns_evidence_provider,
    external_evidence_provider,
    probe,
):
    dependencies = build_live_gate_dependencies(
        runtime_config=runtime_config,
    )

    dependencies.update({
        "provider": provider,
        "write_evidence_provider": write_evidence_provider,
        "dns_evidence_provider": dns_evidence_provider,
        "external_evidence_provider": external_evidence_provider,
        "probe": probe,
    })

    return BoundRuntimeProvider(
        runtime_config=runtime_config,
        dependencies=dependencies,
    )
