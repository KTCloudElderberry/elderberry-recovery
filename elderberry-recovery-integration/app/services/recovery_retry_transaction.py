from datetime import datetime, timezone

from app.db.recovery_retry_approval_repository import (
    record_retry_approval,
)
from app.db.recovery_retry_consumption_repository import (
    record_retry_consumption,
)
from app.db.recovery_retry_generation_repository import (
    record_retry_generation,
)
from app.db.recovery_retry_fencing_binding import (
    record_retry_fencing_binding,
)
from app.services.recovery_retry_submission_guard import (
    inspect_retry_submission_history,
)


def prepare_retry_in_transaction(
    *,
    connection,
    process_lock,
    approval,
    new_attempt_id,
    new_lock_acquired_at,
    now,
):
    process_lock.assert_owned()

    if not connection.in_transaction:
        raise PermissionError(
            "Active retry transaction required"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError(
            "Foreign keys required"
        )

    if not isinstance(now, datetime):
        raise TypeError("Invalid timestamp")

    if now.tzinfo is None:
        raise PermissionError(
            "Timezone required"
        )

    approval.require_fresh(
        now=datetime.now(timezone.utc)
    )

    history = inspect_retry_submission_history(
        connection=connection,
        approval=approval,
        now=now,
    )

    if history["submission_record_present"] is not False:
        raise PermissionError(
            "Existing submission requires reconciliation"
        )

    connection.execute(
        "SAVEPOINT retry_preparation"
    )

    try:
        record_retry_approval(
            connection=connection,
            approval=approval,
            now=now,
        )

        record_retry_consumption(
            connection=connection,
            approval_id=approval.approval_id,
            new_attempt_id=new_attempt_id,
            now=now,
        )

        record_retry_generation(
            connection=connection,
            approval_id=approval.approval_id,
            new_attempt_id=new_attempt_id,
            new_lock_acquired_at=new_lock_acquired_at,
            now=now,
        )

        binding = record_retry_fencing_binding(
            connection=connection,
            approval_id=approval.approval_id,
        )

        rows = connection.execute("""
            SELECT event_id, acquired_at
            FROM main.recovery_execution_locks
            WHERE lock_name = 'GLOBAL_RECOVERY'
        """).fetchall()

        if [tuple(row) for row in rows] != [(
            approval.event_id,
            approval.previous_lock_acquired_at,
        )]:
            raise PermissionError(
                "Original recovery lock changed"
            )

        if connection.execute(
            "PRAGMA foreign_key_check"
        ).fetchall():
            raise PermissionError(
                "Retry foreign key violation"
            )

        process_lock.assert_owned()

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_preparation"
        )

    except BaseException:
        connection.execute(
            "ROLLBACK TO SAVEPOINT retry_preparation"
        )

        connection.execute(
            "RELEASE SAVEPOINT retry_preparation"
        )

        raise

    return {
        "approval_id": approval.approval_id,
        "event_id": approval.event_id,
        "incident_id": approval.incident_id,
        "new_attempt_id": new_attempt_id,
        "new_lock_acquired_at": new_lock_acquired_at,
        "baseline_id": binding["baseline_id"],
        "preparation_complete": True,
        "transaction_committed": False,
        "lock_rotated": False,
        "administrator_attestation_verified": False,
        "live_fencing_verified": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
