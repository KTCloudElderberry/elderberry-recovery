"""Trusted composition of recovery runtime dependencies."""

from dataclasses import dataclass

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
    build_runtime_config,
)
from app.services.recovery_runtime_safety_provider import (
    RuntimeSafetyProvider,
)
from app.services.recovery_runtime_verifier_factory import (
    RuntimeVerificationProvider,
)


@dataclass(frozen=True)
class RecoveryRuntimeAssembly:
    runtime_config: RecoveryRuntimeConfig
    dispatch_provider: RuntimeSafetyProvider

    def __post_init__(self):
        if type(self.runtime_config) is not RecoveryRuntimeConfig:
            raise TypeError("Invalid runtime configuration")

        if type(self.dispatch_provider) is not RuntimeSafetyProvider:
            raise TypeError("Invalid runtime safety provider")

        verification = self.dispatch_provider.verification_provider

        if type(verification) is not RuntimeVerificationProvider:
            raise TypeError("Runtime verification provider required")

        if verification.runtime_config is not self.runtime_config:
            raise PermissionError("Runtime configuration identity mismatch")

    def main_kwargs(self):
        return {
            "runtime_config": self.runtime_config,
            "dispatch_provider": self.dispatch_provider,
        }


def build_runtime_assembly(
    *,
    runtime_config,
    configured_fencing_target_id,
    provider,
    promotion_gate,
    write_gate,
    dns_gate,
    write_evidence_provider,
    dns_evidence_provider,
    external_gate,
    external_evidence_provider,
    probe,
    postgres_identity_provider,
    dns_execution_provider,
):
    """Compose explicitly supplied trusted runtime dependencies.

    This function does not collect evidence, grant execution authority,
    access infrastructure, or start the recovery worker.
    """

    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    for dependency in (
        provider,
        promotion_gate,
        write_gate,
        dns_gate,
        external_gate,
        probe,
    ):
        if dependency is None:
            raise ValueError("Required runtime dependency missing")

    for evidence_provider in (
        write_evidence_provider,
        dns_evidence_provider,
        external_evidence_provider,
        postgres_identity_provider,
        dns_execution_provider,
    ):
        if not callable(evidence_provider):
            raise TypeError("Invalid runtime evidence provider")

    verification = RuntimeVerificationProvider(
        runtime_config=runtime_config,
        postgres_identity_provider=postgres_identity_provider,
        dns_execution_provider=dns_execution_provider,
    )

    safety = RuntimeSafetyProvider(
        configured_fencing_target_id=configured_fencing_target_id,
        provider=provider,
        promotion_gate=promotion_gate,
        write_gate=write_gate,
        dns_gate=dns_gate,
        write_evidence_provider=write_evidence_provider,
        dns_evidence_provider=dns_evidence_provider,
        external_gate=external_gate,
        external_evidence_provider=external_evidence_provider,
        probe=probe,
        verification_provider=verification,
    )

    return RecoveryRuntimeAssembly(
        runtime_config=runtime_config,
        dispatch_provider=safety,
    )
