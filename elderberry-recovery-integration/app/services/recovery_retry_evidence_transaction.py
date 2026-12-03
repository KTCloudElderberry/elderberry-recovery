from datetime import datetime, timezone

from app.services.recovery_retry_transaction import (
    prepare_retry_in_transaction,
)
from app.db.recovery_retry_generation_writer import (
    activate_retry_generation_in_transaction,
)
from app.db.recovery_retry_attestation_writer import (
    record_retry_attestation_in_transaction,
)
from app.services.recovery_retry_observation import (
    record_retry_observation_in_transaction,
)


def prepare_retry_evidence_in_transaction(
    *,
    connection,
    process_lock,
    approval,
    new_attempt_id,
    confirmations,
    baseline,
    assessment,
):
    """Prepare retry evidence without committing or dispatching."""

    process_lock.assert_owned()

    if not connection.in_transaction:
        raise RuntimeError("Active transaction required")

    now = datetime.now(timezone.utc)

    connection.execute(
        "SAVEPOINT retry_evidence_transaction"
    )

    try:
        prepared = prepare_retry_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval=approval,
            new_attempt_id=new_attempt_id,
            new_lock_acquired_at=now,
            now=now,
        )

        if prepared["preparation_complete"] is not True:
            raise PermissionError(
                "Retry preparation incomplete"
            )

        if prepared["baseline_id"] != baseline.baseline_id:
            raise PermissionError(
                "Retry baseline mismatch"
            )

        activated = activate_retry_generation_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval_id=approval.approval_id,
            now=datetime.now(timezone.utc),
        )

        if activated["lock_rotated"] is not True:
            raise PermissionError(
                "Generation activation incomplete"
            )

        attested = record_retry_attestation_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval_id=approval.approval_id,
            confirmations=confirmations,
            now=datetime.now(timezone.utc),
        )

        if attested["attestation_recorded"] is not True:
            raise PermissionError(
                "Retry attestation incomplete"
            )

        observed = record_retry_observation_in_transaction(
            connection=connection,
            process_lock=process_lock,
            approval_id=approval.approval_id,
            baseline=baseline,
            assessment=assessment,
        )

        if observed["observation_recorded"] is not True:
            raise PermissionError(
                "Retry observation incomplete"
            )

        for result in (
            prepared,
            activated,
            attested,
            observed,
        ):
            for key in (
                "transaction_committed",
                "retry_authorized",
                "execution_authorized",
                "promotion_authorized",
            ):
                if result.get(key) is not False:
                    raise PermissionError(
                        "Unexpected authorization or commit"
                    )

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        if not connection.in_transaction:
            raise RuntimeError(
                "Retry transaction ownership lost"
            )

        if connection.execute(
            "PRAGMA foreign_key_check"
        ).fetchone() is not None:
            raise PermissionError(
                "Foreign key violation"
            )

        connection.execute(
            "RELEASE SAVEPOINT retry_evidence_transaction"
        )

        return {
            "approval_id": approval.approval_id,
            "event_id": approval.event_id,
            "incident_id": approval.incident_id,
            "new_attempt_id": new_attempt_id,
            "lock_acquired_at": observed["lock_acquired_at"],
            "baseline_id": observed["baseline_id"],
            "evidence_id": observed["evidence_id"],
            "preparation_complete": True,
            "observation_recorded": True,
            "journal_recorded": False,
            "transaction_committed": False,
            "independently_verified": False,
            "retry_authorized": False,
            "execution_authorized": False,
            "promotion_authorized": False,
        }

    except BaseException:
        if connection.in_transaction:
            connection.execute(
                "ROLLBACK TO SAVEPOINT retry_evidence_transaction"
            )
            connection.execute(
                "RELEASE SAVEPOINT retry_evidence_transaction"
            )
        raise
