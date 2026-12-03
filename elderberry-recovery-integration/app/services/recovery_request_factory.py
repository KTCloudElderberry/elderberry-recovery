"""Construct successor requests without granting execution authority."""

from datetime import datetime, timezone
from secrets import token_hex
from uuid import uuid4

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    STAGE_ORDER,
)

from app.models.cnpg_promotion import CNPGPromotionRequest
from app.models.postgres_write_verification import PostgresWriteRequest
from app.models.cloudflare_dns import CloudflareDNSRequest
from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)

from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)


def build_successor_request(
    *,
    stage_service,
    current_request,
    target_fields,
):
    """Build one fresh request from verified durable history."""

    if type(stage_service) is not RecoveryStageExecutionService:
        raise TypeError("Invalid stage execution service")

    if type(target_fields) is not dict:
        raise TypeError("Invalid target configuration")

    service = stage_service
    lock = service._process_lock

    lock.assert_owned()

    operation = service._operation(current_request)

    history = service._history(
        operation,
        include_current=True,
    )

    service._assert_active(operation, history)

    index = STAGE_ORDER.index(operation.stage)

    if index >= len(STAGE_ORDER) - 1:
        raise ValueError("Final stage has no successor")

    if (
        len(history) != index + 1
        or tuple(
            entry.operation.stage
            for entry in history
        ) != STAGE_ORDER[:index + 1]
        or any(
            type(entry) is not JournalEntry
            or not (
                (
                    entry.status is JournalStatus.VERIFIED
                    and entry.revision == 3
                )
                or (
                    position == 0
                    and index > 0
                    and entry.status
                        is JournalStatus.MANUAL_ATTESTED
                    and entry.revision == 1
                    and entry.operation.stage == STAGE_ORDER[0]
                )
            )
            for position, entry in enumerate(history)
        )
    ):
        raise PermissionError(
            "Verified predecessor history required"
        )

    ids = tuple(
        entry.operation.operation_id
        for entry in history
    )

    from app.db.recovery_stage_evidence_repository import (
        RecoveryStageEvidenceRepository,
    )

    evidence_repository = RecoveryStageEvidenceRepository(
        connection=service._connection,
        process_lock=lock,
    )

    evidence = tuple(
        evidence_repository.load(operation_id)
        for operation_id in ids
    )

    evidence_repository.assert_durable_predecessors(
        predecessors=history,
        evidence=evidence,
    )

    if history[0].status is JournalStatus.MANUAL_ATTESTED:
        from app.services.recovery_predecessor_status import (
            load_completed_predecessor,
        )

        load_completed_predecessor(
            connection=service._connection,
            process_lock=lock,
            entry=history[0],
        )

        lock.assert_owned()

    models = (
        CNPGPromotionRequest,
        PostgresWriteRequest,
        CloudflareDNSRequest,
        ExternalServiceVerificationRequest,
    )

    fields = (
        {
            "kubernetes_cluster_id",
            "namespace",
            "cluster_name",
            "cluster_uid",
        },
        {
            "kubernetes_cluster_id",
            "namespace",
            "cluster_name",
            "cluster_uid",
            "primary_instance",
            "database_target_id",
            "database_name",
            "probe_schema",
            "probe_table",
        },
        {
            "zone_name",
            "previous_record",
            "desired_record",
        },
        {
            "target",
            "required_consecutive_successes",
            "minimum_probe_interval_seconds",
            "verification_window_seconds",
        },
    )

    if index == 1:
        from app.models.cnpg_promotion import (
            CNPGPromotionVerificationResult,
            CNPGPromotionVerificationStatus,
        )

        promotion = evidence[-1]

        if (
            type(current_request) is not CNPGPromotionRequest
            or promotion.request != current_request
            or type(promotion.observation)
                is not CNPGPromotionVerificationResult
        ):
            raise PermissionError(
                "DURABLE_PROMOTION_EVIDENCE_REQUIRED"
            )

        observation = (
            CNPGPromotionVerificationResult.model_validate(
                promotion.observation.model_dump()
            )
        )

        if (
            observation.request != current_request
            or observation.status
                is not CNPGPromotionVerificationStatus.VERIFIED
            or observation.primary_role_confirmed is not True
            or observation.operator_state_confirmed is not True
            or observation.observed_cluster_uid
                != current_request.cluster_uid
            or observation.verifier != history[-1].verifier
            or observation.verifier == history[-1].executor
            or observation.checked_at != history[-1].verified_at
            or observation.evidence_reference
                != history[-1].verification_evidence_reference
        ):
            raise PermissionError(
                "DURABLE_PROMOTION_EVIDENCE_MISMATCH"
            )

        primary = observation.observed_primary_instance

        if (
            type(primary) is not str
            or not primary
            or primary != primary.strip()
            or len(primary) > 253
            or any(ord(char) < 33 for char in primary)
        ):
            raise PermissionError(
                "DURABLE_PRIMARY_IDENTITY_REQUIRED"
            )

        for name in (
            "kubernetes_cluster_id",
            "namespace",
            "cluster_name",
            "cluster_uid",
        ):
            if target_fields.get(name) != getattr(
                current_request, name
            ):
                raise PermissionError(
                    "DURABLE_PROMOTION_TARGET_MISMATCH"
                )

        if (
            "primary_instance" in target_fields
            and target_fields["primary_instance"] != primary
        ):
            raise PermissionError(
                "DURABLE_PRIMARY_IDENTITY_MISMATCH"
            )

        target_fields = dict(target_fields)
        target_fields["primary_instance"] = primary

    if set(target_fields) != fields[index]:
        raise ValueError(
            "Unexpected successor target fields"
        )

    values = {
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "operation_id": str(uuid4()),
        "requested_at": datetime.now(timezone.utc),
    }

    predecessor_names = (
        "fencing_operation_id",
        "promotion_operation_id",
        "write_operation_id",
        "dns_operation_id",
    )

    values.update(
        zip(predecessor_names, ids)
    )

    values.update(target_fields)

    if index == 1:
        values["probe_token"] = token_hex(32)

    request = models[index](**values)

    successor = service._operation(request)

    if (
        successor.stage != STAGE_ORDER[index + 1]
        or successor.event_id != operation.event_id
        or successor.incident_id != operation.incident_id
        or successor.attempt_id != operation.attempt_id
        or successor.lock_acquired_at
            != operation.lock_acquired_at
        or successor.predecessor_operation_ids != ids
        or successor.operation_id in ids
    ):
        raise RuntimeError(
            "Successor operation context mismatch"
        )

    service._assert_fresh(successor)

    lock.assert_owned()

    current = service._history(
        operation,
        include_current=True,
    )

    if current != history:
        raise RuntimeError(
            "Predecessor history changed"
        )

    service._assert_active(operation, current)

    evidence_repository.assert_durable_predecessors(
        predecessors=current,
        evidence=evidence,
    )

    lock.assert_owned()

    return request
