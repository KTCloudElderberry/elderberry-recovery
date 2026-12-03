"""Bind trusted safety dependencies to a recovery attempt."""

from dataclasses import dataclass

from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
)
from app.models.recovery_execution_journal import (
    JournalStatus,
    STAGE_ORDER,
)


@dataclass(frozen=True)
class RuntimeSafetyProvider:
    configured_fencing_target_id: str
    provider: object
    promotion_gate: object
    write_gate: object
    dns_gate: object
    write_evidence_provider: object
    dns_evidence_provider: object
    external_gate: object
    external_evidence_provider: object
    probe: object
    verification_provider: object = None

    def __post_init__(self):
        if (
            type(self.configured_fencing_target_id) is not str
            or not self.configured_fencing_target_id.strip()
        ):
            raise ValueError("Invalid fencing target")

        for callback in (
            self.write_evidence_provider,
            self.dns_evidence_provider,
            self.external_evidence_provider,
        ):
            if not callable(callback):
                raise TypeError("Invalid evidence provider")

        if self.external_gate is None or self.probe is None:
            raise ValueError("External dependencies required")

        if (
            self.verification_provider is not None
            and not callable(self.verification_provider)
        ):
            raise TypeError("Invalid verification provider")

    def __call__(
        self,
        *,
        successor,
        connection,
        process_lock,
    ):
        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        operation = successor.operation

        if (
            successor.status is not JournalStatus.INTENT_RECORDED
            or successor.revision != 0
            or operation.stage not in STAGE_ORDER[1:]
        ):
            raise PermissionError("Invalid successor context")

        service = RecoveryStageSafetyService(
            process_lock=process_lock,
            configured_fencing_target_id=(
                self.configured_fencing_target_id
            ),
            provider=self.provider,
            promotion_gate=self.promotion_gate,
            write_gate=self.write_gate,
            dns_gate=self.dns_gate,
            connection=connection,
            lock_acquired_at=operation.lock_acquired_at,
            write_evidence_provider=(
                self.write_evidence_provider
            ),
            dns_evidence_provider=(
                self.dns_evidence_provider
            ),
            external_gate=self.external_gate,
            external_evidence_provider=(
                self.external_evidence_provider
            ),
        )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError(
                "Unexpected safety provider transaction"
            )

        dependencies = {
            "safety_service": service,
            "probe": (
                self.probe
                if operation.stage is STAGE_ORDER[-1]
                else None
            ),
        }

        if (
            operation.stage in STAGE_ORDER[1:4]
            and self.verification_provider is not None
        ):
            dependencies["verification_provider"] = (
                self.verification_provider
            )

        return dependencies
