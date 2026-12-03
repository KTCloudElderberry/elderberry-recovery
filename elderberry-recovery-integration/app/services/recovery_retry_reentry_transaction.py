import json
from datetime import datetime, timezone

from app.services.recovery_retry_evidence_transaction import (
    prepare_retry_evidence_in_transaction,
)
from app.services.manual_recovery_reentry import (
    prepare_manual_recovery_reentry,
)


def prepare_retry_reentry_in_transaction(
    *,
    connection,
    process_lock,
    approval,
    new_attempt_id,
    confirmations,
    baseline,
    assessment,
    manual_fencing_target,
    cnpg_target,
    safety_observation,
    safety_started_at,
):
    """Prepare retry reentry without committing or dispatching."""

    process_lock.assert_owned()

    if not connection.in_transaction:
        raise RuntimeError("Active transaction required")

    connection.execute(
        "SAVEPOINT retry_reentry_transaction"
    )

    try:
        prepared = prepare_retry_evidence_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval=approval,
            new_attempt_id=new_attempt_id,
            confirmations=confirmations,
            baseline=baseline,
            assessment=assessment,
        )

        if prepared["observation_recorded"] is not True:
            raise PermissionError(
                "Retry observation required"
            )

        rows = connection.execute("""
            SELECT baseline_id, evidence_json
            FROM main.manual_fencing_observations
            WHERE evidence_id = ?
        """, (
            prepared["evidence_id"],
        )).fetchall()

        if len(rows) != 1:
            raise PermissionError(
                "Durable observation required"
            )

        if rows[0][0] != prepared["baseline_id"]:
            raise PermissionError(
                "Observation baseline mismatch"
            )

        observation = json.loads(rows[0][1])

        if type(observation) is not dict:
            raise PermissionError(
                "Invalid observation payload"
            )

        if (
            observation.get("status") != "UNKNOWN"
            or observation.get("aws_checks_complete")
                is not True
            or observation.get("historical_wal_satisfied")
                is not True
            or observation.get("fencing_mode")
                != "AWS_COMPUTE"
            or observation.get("execution_authorized")
                is not False
            or observation.get("promotion_authorized")
                is not False
        ):
            raise PermissionError(
                "Retry observation unsatisfied"
            )

        observation["evidence_id"] = (
            prepared["evidence_id"]
        )

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        generation = datetime.fromisoformat(
            prepared["lock_acquired_at"]
        )

        if generation.tzinfo is None:
            raise PermissionError(
                "Timezone-aware generation required"
            )

        if generation.isoformat() != prepared["lock_acquired_at"]:
            raise PermissionError(
                "Noncanonical generation timestamp"
            )

        reentry = prepare_manual_recovery_reentry(
            connection=connection,
            process_lock=process_lock,
            event_id=approval.event_id,
            incident_id=approval.incident_id,
            lock_acquired_at=generation,
            manual_fencing_target=manual_fencing_target,
            cnpg_target=cnpg_target,
            safety_observation=safety_observation,
            safety_started_at=safety_started_at,
            manual_observation=observation,
            participate_in_transaction=True,
        )

        if not connection.in_transaction:
            raise RuntimeError(
                "Retry reentry transaction lost"
            )

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        if connection.execute(
            "PRAGMA foreign_key_check"
        ).fetchone() is not None:
            raise PermissionError(
                "Foreign key violation"
            )

        connection.execute(
            "RELEASE SAVEPOINT retry_reentry_transaction"
        )

        return {
            "approval_id": approval.approval_id,
            "event_id": approval.event_id,
            "incident_id": approval.incident_id,
            "new_attempt_id": new_attempt_id,
            "lock_acquired_at": prepared["lock_acquired_at"],
            "evidence_id": prepared["evidence_id"],
            "reentry_result": reentry,
            "transaction_committed": False,
            "independently_verified": False,
            "retry_authorized": False,
            "execution_authorized": False,
            "promotion_authorized": False,
        }

    except BaseException:
        if connection.in_transaction:
            connection.execute(
                "ROLLBACK TO SAVEPOINT retry_reentry_transaction"
            )
            connection.execute(
                "RELEASE SAVEPOINT retry_reentry_transaction"
            )
        raise
