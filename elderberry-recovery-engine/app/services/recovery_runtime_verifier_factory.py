"""Construct independent verifiers from trusted runtime configuration."""

from app.models.recovery_execution_journal import STAGE_ORDER

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)

from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)

from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
)

from app.services.cloudflare_dns_verifier import (
    CloudflareDNSVerifier,
)


def build_runtime_verifier(*, runtime_config, stage):
    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    external = runtime_config.external_safety_config
    dns = external.dns_config
    write = dns.write_config
    promotion = write.promotion_config

    if stage is STAGE_ORDER[1]:
        return CNPGPromotionVerifier(
            config=promotion,
            expected_executor="live:cnpg-sdk",
            expected_verifier="live:cnpg-readback",
        )

    if stage is STAGE_ORDER[2]:
        return PostgresWriteVerifier(
            config=write,
            expected_executor="live:postgres-writer",
            expected_verifier="live:postgres-readback",
        )

    if stage is STAGE_ORDER[3]:
        return CloudflareDNSVerifier(
            config=dns,
            expected_executor="live:cloudflare-dns",
            expected_verifier="live:cloudflare-dns-readback",
        )

    raise PermissionError(
        "Unsupported independent verification stage"
    )


from dataclasses import dataclass

from app.models.recovery_execution_journal import (
    JournalStatus,
    SUCCESS_OUTCOMES,
)


@dataclass(frozen=True)
class RuntimeVerificationProvider:
    runtime_config: RecoveryRuntimeConfig
    postgres_identity_provider: object
    dns_execution_provider: object

    def __post_init__(self):
        if type(self.runtime_config) is not RecoveryRuntimeConfig:
            raise TypeError("Invalid runtime configuration")

        for provider in (
            self.postgres_identity_provider,
            self.dns_execution_provider,
        ):
            if not callable(provider):
                raise TypeError(
                    "Invalid durable evidence provider"
                )

    def __call__(
        self,
        *,
        successor,
        submitted,
        dispatch_result,
    ):
        operation = successor.operation

        if (
            successor.status
                is not JournalStatus.INTENT_RECORDED
            or successor.revision != 0
            or submitted.operation != operation
            or submitted.status
                is not JournalStatus.RESULT_RECORDED
            or submitted.revision != 2
            or operation.stage not in STAGE_ORDER[1:4]
        ):
            raise PermissionError(
                "Invalid verification context"
            )

        if (
            type(dispatch_result) is not dict
            or dispatch_result.get("operation_id")
                != operation.operation_id
            or dispatch_result.get("stage")
                != operation.stage.value
            or dispatch_result.get("processed_action")
                != "PREPARE_STAGE"
            or dispatch_result.get(
                "automatic_retry_authorized"
            ) is not False
        ):
            raise PermissionError(
                "Invalid dispatch result context"
            )

        expected_executor = {
            STAGE_ORDER[1]: "live:cnpg-sdk",
            STAGE_ORDER[2]: "live:postgres-writer",
            STAGE_ORDER[3]: "live:cloudflare-dns",
        }[operation.stage]

        if (
            submitted.outcome
                is not SUCCESS_OUTCOMES[operation.stage]
            or submitted.executor != expected_executor
            or submitted.execution_completed_at is None
            or not submitted.execution_evidence_reference
        ):
            raise PermissionError(
                "Successful durable execution evidence required"
            )

        verifier = build_runtime_verifier(
            runtime_config=self.runtime_config,
            stage=operation.stage,
        )

        execution = None
        system_identifier = None

        if operation.stage is STAGE_ORDER[2]:
            system_identifier = (
                self.postgres_identity_provider(
                    operation=operation,
                    submitted=submitted,
                )
            )

            if (
                type(system_identifier) is not str
                or not system_identifier.isascii()
                or not system_identifier.isdecimal()
                or len(system_identifier) > 20
                or not (
                    0 < int(system_identifier)
                    <= 18446744073709551615
                )
            ):
                raise PermissionError(
                    "Trusted PostgreSQL identity unavailable"
                )

        if operation.stage is STAGE_ORDER[3]:
            from app.models.cloudflare_dns import (
                CloudflareDNSExecutionResult,
                CloudflareDNSExecutionStatus,
            )

            execution = self.dns_execution_provider(
                operation=operation,
                submitted=submitted,
            )

            if (
                type(execution)
                    is not CloudflareDNSExecutionResult
                or execution.request.operation_id
                    != operation.operation_id
                or execution.request.event_id
                    != operation.event_id
                or execution.request.incident_id
                    != operation.incident_id
                or execution.status
                    is not CloudflareDNSExecutionStatus.UPDATED
                or execution.executor
                    != "live:cloudflare-dns"
                or execution.api_success_confirmed is not True
                or execution.update_confirmed is not True
                or execution.observed_record
                    != execution.request.desired_record
                or execution.evidence_reference
                    != (
                        "live:cloudflare:receipt:"
                        + operation.operation_id
                    )
                or execution.evidence_reference
                    != submitted.execution_evidence_reference
                or execution.completed_at
                    != submitted.execution_completed_at
            ):
                raise PermissionError(
                    "Durable DNS execution evidence mismatch"
                )

        return {
            "verifier": verifier,
            "execution": execution,
            "expected_system_identifier":
                system_identifier,
        }
