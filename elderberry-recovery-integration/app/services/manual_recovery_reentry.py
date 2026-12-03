"""Prepare administrator-attested recovery reentry."""

import os
from datetime import datetime, timezone
from uuid import uuid4

from app.models.primary_fencing import FencingRequest
from app.models.cnpg_promotion import CNPGPromotionRequest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)

from app.services.manual_fencing_journal_service import (
    build_bound_manual_fencing_journal,
)

from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
)


def prepare_manual_recovery_reentry(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
    lock_acquired_at,
    manual_fencing_target,
    cnpg_target,
    safety_observation,
    safety_started_at,
    manual_observation,
    participate_in_transaction=False,
):
    """Persist recovery reentry without infrastructure dispatch."""

    process_lock.assert_owned()

    if type(participate_in_transaction) is not bool:
        raise TypeError("Invalid transaction ownership")

    if participate_in_transaction:
        if not connection.in_transaction:
            raise RuntimeError(
                "Active outer transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

    elif connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if any(
        os.environ.get(key) != "true"
        for key in (
            "ELDERBERRY_AUTO_RECOVERY_ENABLED",
            "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        )
    ):
        raise PermissionError("AUTOMATIC_EXECUTION_DISABLED")

    if (
        type(manual_fencing_target) is not dict
        or set(manual_fencing_target) != {
            "fencing_target_id",
            "cluster_uid",
            "database_target_id",
        }
    ):
        raise PermissionError("MANUAL_TARGET_UNAVAILABLE")

    if (
        type(cnpg_target) is not dict
        or set(cnpg_target) != {
            "kubernetes_cluster_id",
            "namespace",
            "cluster_name",
            "cluster_uid",
        }
    ):
        raise PermissionError("CNPG_TARGET_UNAVAILABLE")

    if (
        cnpg_target["cluster_uid"]
        != manual_fencing_target["cluster_uid"]
    ):
        raise PermissionError("CNPG_CLUSTER_UID_MISMATCH")

    if (
        type(manual_observation) is not dict
        or manual_observation.get("status") != "UNKNOWN"
        or manual_observation.get("aws_checks_complete")
            is not True
        or manual_observation.get("historical_wal_satisfied")
            is not True
        or manual_observation.get("execution_authorized")
            is not False
        or manual_observation.get("promotion_authorized")
            is not False
    ):
        raise PermissionError("MANUAL_OBSERVATION_UNSATISFIED")

    if safety_observation.incident_id != incident_id:
        raise PermissionError("SAFETY_INCIDENT_MISMATCH")

    if safety_observation.replication.status.value not in (
        "PASS", "UNKNOWN",
    ):
        raise PermissionError(
            "RECOVERY_READINESS_UNSATISFIED"
        )

    now = datetime.now(timezone.utc)

    checks = (
        safety_observation.recovery_site,
        safety_observation.standby_readiness,
    )

    if any(
        check.status.value != "PASS"
        for check in checks
    ):
        raise PermissionError("RECOVERY_READINESS_UNSATISFIED")

    timestamps = (
        safety_observation.collected_at,
        safety_observation.replication.checked_at,
        *(check.checked_at for check in checks),
    )

    if (
        not isinstance(safety_started_at, datetime)
        or safety_started_at.utcoffset() is None
    ):
        raise PermissionError("SAFETY_START_INVALID")

    for timestamp in timestamps:
        if (
            timestamp.utcoffset() is None
            or not safety_started_at <= timestamp <= now
            or not 0 <= (
                now - timestamp
            ).total_seconds() <= 30
        ):
            raise PermissionError("RECOVERY_READINESS_STALE")

    from app.services.recovery_retry_attempt import (
        resolve_recovery_attempt,
    )

    attempt_id = resolve_recovery_attempt(
        connection=connection,
        event_id=event_id,
        incident_id=incident_id,
        lock_acquired_at=lock_acquired_at.isoformat(),
    )

    fencing_request = FencingRequest(
        event_id=event_id,
        incident_id=incident_id,
        operation_id=str(uuid4()),
        target_id=manual_fencing_target["fencing_target_id"],
        requested_at=now,
    )

    fencing_operation = build_journal_operation(
        request=fencing_request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_acquired_at,
    )

    fencing_intent = JournalEntry(
        operation=fencing_operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=now,
        reason="Administrator-attested fencing intent",
    )

    evidence = build_bound_manual_fencing_journal(participate_in_transaction=participate_in_transaction, 
        connection=connection,
        process_lock=process_lock,
        operation=fencing_operation,
    )

    if evidence.evidence_id != manual_observation.get(
        "evidence_id"
    ):
        raise PermissionError("MANUAL_OBSERVATION_CHANGED")

    if evidence.independently_verified is not False:
        raise PermissionError("MANUAL_AUTHORITY_CONFLICT")

    successor_request = CNPGPromotionRequest(
        event_id=event_id,
        incident_id=incident_id,
        operation_id=str(uuid4()),
        fencing_operation_id=fencing_request.operation_id,
        requested_at=datetime.now(timezone.utc),
        **cnpg_target,
    )

    successor_operation = build_journal_operation(
        request=successor_request,
        attempt_id=attempt_id,
        lock_acquired_at=lock_acquired_at,
    )

    successor_intent = JournalEntry(
        operation=successor_operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
        recorded_at=datetime.now(timezone.utc),
        reason="CNPG promotion intent template",
    )

    process_lock.assert_owned()

    repository = RecoveryOrchestrationRepository(
        connection=connection,
        process_lock=process_lock,
        participate_in_transaction=(
            participate_in_transaction
        ),
    )

    return repository.resume_manual_fencing_owned(
        fencing_intent=fencing_intent,
        fencing_request_json=(
            fencing_request.model_dump_json()
        ),
        manual_evidence=evidence,
        successor_intent=successor_intent,
        successor_request_json=(
            successor_request.model_dump_json()
        ),
        recovery_site_ready=True,
        replication_ready=(
            evidence.historical_wal_satisfied is True
        ),
        standby_ready=True,
        safety_observed_at=min(timestamps),
        participate_in_transaction=(
            participate_in_transaction
        ),
    )
