"""Assemble bound downstream recovery dependencies."""

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)

from app.services.recovery_live_gate_factory import (
    build_bound_live_runtime,
)

from app.services.cloudflare_downstream_collector import (
    build_dns_evidence_provider,
)

from app.services.external_downstream_collector import (
    build_external_evidence_provider,
)

from app.services.external_dns_readback import (
    observe_external_dns,
)


from app.services.postgres_bound_evidence import (
    PostgresBoundEvidenceProvider,
)


from app.services.recovery_ingress_observer import (
    build_recovery_ingress_observer,
)
from app.services.external_health_observer import (
    ExternalHealthObserver,
)


from app.services.external_service_health_probe import (
    ExternalServiceHealthProbe,
)

from app.services.external_service_probe import (
    ExternalServiceProbe,
)


def build_downstream_runtime(
    *,
    runtime_config,
    provider,
    write_evidence_provider=None,
    recovery_ingress_observer=None,
    external_origin_observer=None,
    probe=None,
):
    if recovery_ingress_observer is None:
        recovery_ingress_observer = build_recovery_ingress_observer()

    if external_origin_observer is None:
        external_origin_observer = ExternalHealthObserver()

    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    if provider is None:
        raise PermissionError(
            "Missing runtime infrastructure dependency"
        )

    if probe is None:
        external = runtime_config.external_safety_config

        if not external.target.service_health_only:
            raise PermissionError(
                "Explicit service-health policy required"
            )

        probe = ExternalServiceProbe(
            config=external,
            backend=ExternalServiceHealthProbe(
                provider_id=external.probe_provider,
            ),
        )

    if write_evidence_provider is None:
        write_evidence_provider = PostgresBoundEvidenceProvider(
            provider_id=(
                runtime_config.external_safety_config
                .dns_config.write_config.observation_provider
            ),
        )

    for name, dependency in (
        ("write_evidence_provider", write_evidence_provider),
        ("recovery_ingress_observer", recovery_ingress_observer),
        ("external_origin_observer", external_origin_observer),
    ):
        if not callable(dependency):
            raise TypeError(
                "Missing runtime dependency: " + name
            )

    external = runtime_config.external_safety_config
    dns = external.dns_config

    dns_provider = build_dns_evidence_provider(
        provider_id=dns.observation_provider,
        recovery_ingress_observer=recovery_ingress_observer,
    )

    external_provider = build_external_evidence_provider(
        provider_id=external.observation_provider,
        dns_observer=observe_external_dns,
        origin_observer=external_origin_observer,
    )

    return build_bound_live_runtime(
        runtime_config=runtime_config,
        provider=provider,
        write_evidence_provider=write_evidence_provider,
        dns_evidence_provider=dns_provider,
        external_evidence_provider=external_provider,
        probe=probe,
    )
