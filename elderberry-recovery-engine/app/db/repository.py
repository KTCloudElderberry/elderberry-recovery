from datetime import datetime, timezone

from app.db.database import get_connection
from app.db.notification_outbox import insert_recovery_alert
from app.models.events import FailureEvent
from app.models.recovery import RecoveryState, RecoveryStatus
from app.models.verification import (
    RecoveryVerificationResult,
    VerificationStatus,
)


def save_recovery(
    event: FailureEvent,
    state: RecoveryState,
    history: list[RecoveryState] | None = None,
) -> None:
    if state.event_id != str(event.event_id):
        raise ValueError("Event ID mismatch")

    if history is None:
        history = [RecoveryState(event_id=state.event_id), state]

    if not history or history[-1] != state:
        raise ValueError("History does not match final state")

    if any(item.event_id != state.event_id for item in history):
        raise ValueError("History event ID mismatch")

    with get_connection() as connection:
        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, failure_type, source, detected_at,
             description, status, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(event.event_id),
                event.failure_type.value,
                event.source,
                event.detected_at.isoformat(),
                event.description,
                state.status.value,
                state.reason,
            ),
        )

        previous_status = None

        for item in history:
            connection.execute(
                """
                INSERT INTO recovery_audit_logs
                (event_id, from_status, to_status, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    str(event.event_id),
                    previous_status,
                    item.status.value,
                    item.reason or (
                        "Failure event received"
                        if previous_status is None else ""
                    ),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

            previous_status = item.status.value


def save_approval(
    event_id: str,
    expected_status: RecoveryStatus,
    new_state: RecoveryState,
) -> bool:
    if new_state.event_id != event_id:
        raise ValueError("Event ID mismatch")

    if expected_status != RecoveryStatus.WAITING_APPROVAL:
        raise ValueError("Approval requires WAITING_APPROVAL")

    if new_state.status not in (
        RecoveryStatus.RECOVERING,
        RecoveryStatus.HOLD,
    ):
        raise ValueError("Invalid approval target status")

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE recovery_events
            SET status = ?, reason = ?
            WHERE event_id = ? AND status = ?
            """,
            (
                new_state.status.value,
                new_state.reason,
                event_id,
                expected_status.value,
            ),
        )

        if cursor.rowcount != 1:
            return False

        connection.execute(
            """
            INSERT INTO recovery_audit_logs
            (event_id, from_status, to_status, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event_id,
                expected_status.value,
                new_state.status.value,
                new_state.reason,
                datetime.now(timezone.utc).isoformat(),
            ),
        )


        insert_recovery_alert(
            connection,
            event_id,
            new_state.status,
            new_state.reason,
        )

    return True


def get_recovery_state(event_id: str) -> RecoveryState | None:
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT event_id, status, reason
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

    if row is None:
        return None

    return RecoveryState(
        event_id=row["event_id"],
        status=RecoveryStatus(row["status"]),
        reason=row["reason"],
    )


class RecoveryLockConflict(Exception):
    """Another recovery operation holds the global lock."""


def save_recovery_guarded(
    event: FailureEvent,
    state: RecoveryState,
    history: list[RecoveryState],
    incident_id: str | None = None,
    external_event_id: str | None = None,
    diagnosis_payload: dict | None = None,
    *,
    automatic_reservation: bool = False,
) -> None:
    """Atomically save an event, its audit history, and execution lock."""
    import sqlite3
    import os

    if (
        diagnosis_payload is not None
        and diagnosis_payload.get(
            "status", "firing"
        ) != "firing"
    ):
        raise ValueError(
            "Only firing may create a recovery event"
        )

    if state.event_id != str(event.event_id):
        raise ValueError("Event ID mismatch")

    if not history or history[-1] != state:
        raise ValueError("History does not match final state")

    if any(item.event_id != state.event_id for item in history):
        raise ValueError("History event ID mismatch")

    if state.status == RecoveryStatus.RECOVERING:
        raise ValueError(
            "Trusted execution authorization is not implemented"
        )

    if type(automatic_reservation) is not bool:
        raise ValueError("Invalid reservation policy")

    if automatic_reservation:

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise ValueError(
                "Automatic recovery is disabled"
            )

        if (
            event.failure_type.value != "SITE_OUTAGE"
            or state.status is not RecoveryStatus.VALIDATING
            or not incident_id
            or not external_event_id
            or type(diagnosis_payload) is not dict
            or diagnosis_payload.get("status") != "firing"
        ):
            raise ValueError(
                "Invalid automatic recovery reservation"
            )

        if tuple(
            item.status for item in history
        ) != (
            RecoveryStatus.DETECTED,
            RecoveryStatus.VALIDATING,
        ):
            raise ValueError(
                "Invalid automatic reservation history"
            )

    elif state.status is RecoveryStatus.VALIDATING:
        raise ValueError(
            "Explicit automatic reservation required"
        )

    requires_lock = (
        automatic_reservation
        or state.status in (
            RecoveryStatus.RECOVERING,
            RecoveryStatus.WAITING_APPROVAL,
        )
    )

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        if requires_lock:
            existing = connection.execute(
                """
                SELECT event_id
                FROM recovery_execution_locks
                WHERE lock_name = ?
                """,
                ("GLOBAL_RECOVERY",),
            ).fetchone()

            if existing is not None:
                raise RecoveryLockConflict(
                    f"Recovery lock held by {existing['event_id']}"
                )

        connection.execute(
            """
            INSERT INTO recovery_events
            (event_id, incident_id, failure_type, source, detected_at,
             description, status, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(event.event_id),
                incident_id,
                event.failure_type.value,
                event.source,
                event.detected_at.isoformat(),
                event.description,
                state.status.value,
                state.reason,
            ),
        )

        previous_status = None

        for item in history:
            connection.execute(
                """
                INSERT INTO recovery_audit_logs
                (event_id, from_status, to_status, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    str(event.event_id),
                    previous_status,
                    item.status.value,
                    item.reason or (
                        "Failure event received"
                        if previous_status is None else ""
                    ),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            previous_status = item.status.value

        if requires_lock:
            connection.execute(
                """
                INSERT INTO recovery_execution_locks
                (lock_name, event_id, acquired_at)
                VALUES (?, ?, ?)
                """,
                (
                    "GLOBAL_RECOVERY",
                    str(event.event_id),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )



        insert_recovery_alert(
            connection,
            str(event.event_id),
            state.status,
            state.reason,
        )

        if external_event_id is not None:
            if not incident_id:
                raise ValueError(
                    "incident_id is required for diagnosis history"
                )

            connection.execute(
                """
                INSERT INTO diagnosis_event_history
                (external_event_id, incident_id, recovery_event_id,
                 failure_type, source, detected_at,
                 diagnosis_result_json, evidence_json,
                 replication_lag_seconds, ready_pods,
                 desired_pods, context_json,
                 status, resolved_at, payload_sha256)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    external_event_id,
                    incident_id,
                    str(event.event_id),
                    event.failure_type.value,
                    event.source,
                    event.detected_at.isoformat(),
                    diagnosis_payload.get("diagnosis_result_json")
                    if diagnosis_payload else None,
                    diagnosis_payload.get("evidence_json")
                    if diagnosis_payload else None,
                    diagnosis_payload.get("replication_lag_seconds")
                    if diagnosis_payload else None,
                    diagnosis_payload.get("ready_pods")
                    if diagnosis_payload else None,
                    diagnosis_payload.get("desired_pods")
                    if diagnosis_payload else None,
                    diagnosis_payload.get("context_json")
                    if diagnosis_payload else None,
                    "firing",
                    None,
                    diagnosis_payload.get("payload_sha256")
                    if diagnosis_payload else None,
                ),
            )



def transition_recovery_guarded(
    event_id: str,
    new_status: RecoveryStatus,
    reason: str,
) -> RecoveryState:
    """Transition a locked recovery and persist its audit atomically."""
    from app.core.state_machine import transition

    if new_status == RecoveryStatus.RECOVERING:
        raise ValueError(
            "Trusted execution authorization is not implemented"
        )

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        row = connection.execute(
            """
            SELECT e.event_id, e.status, e.reason
            FROM recovery_events AS e
            JOIN recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = ?
            """,
            (event_id, "GLOBAL_RECOVERY"),
        ).fetchone()

        if row is None:
            raise ValueError("Recovery event does not own the global lock")

        current = RecoveryState(
            event_id=row["event_id"],
            status=RecoveryStatus(row["status"]),
            reason=row["reason"],
        )

        updated = transition(current, new_status, reason)

        cursor = connection.execute(
            """
            UPDATE recovery_events
            SET status = ?, reason = ?
            WHERE event_id = ? AND status = ?
            """,
            (
                updated.status.value,
                updated.reason,
                event_id,
                current.status.value,
            ),
        )

        if cursor.rowcount != 1:
            raise ValueError("Recovery state changed concurrently")

        connection.execute(
            """
            INSERT INTO recovery_audit_logs
            (event_id, from_status, to_status, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event_id,
                current.status.value,
                updated.status.value,
                updated.reason,
                datetime.now(timezone.utc).isoformat(),
            ),
        )


        insert_recovery_alert(
            connection,
            event_id,
            updated.status,
            updated.reason,
        )

    return updated



def finalize_recovery_guarded(
    event_id: str,
    verification: RecoveryVerificationResult,
) -> RecoveryState:
    """Legacy finalization is disabled."""
    raise ValueError(
        'trusted evidence required: Finalization requires verified stage history and owned recovery completion'
    )



def record_recovery_verification_issue_guarded(
    event_id: str,
    verification: RecoveryVerificationResult,
) -> RecoveryState:
    """Record a verification issue without releasing the recovery lock."""

    from app.core.state_machine import transition

    if not isinstance(verification, RecoveryVerificationResult):
        raise TypeError("A valid verification result is required")

    if verification.verified is not False:
        raise ValueError("Verification issue must not be verified")

    if verification.status == VerificationStatus.FAILED:
        new_status = RecoveryStatus.FAILED
    elif verification.status == VerificationStatus.UNKNOWN:
        new_status = RecoveryStatus.HOLD
    else:
        raise ValueError("Only FAILED or UNKNOWN verification is allowed")

    reason = "; ".join(verification.reasons)
    if not reason:
        reason = f"Recovery verification: {verification.status.value}"

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        row = connection.execute(
            """
            SELECT e.event_id, e.status, e.reason
            FROM recovery_events AS e
            JOIN recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = ?
            """,
            (event_id, "GLOBAL_RECOVERY"),
        ).fetchone()

        if row is None:
            raise ValueError(
                "Recovery event does not own the global lock"
            )

        current = RecoveryState(
            event_id=row["event_id"],
            status=RecoveryStatus(row["status"]),
            reason=row["reason"],
        )

        if current.status != RecoveryStatus.VERIFYING:
            raise ValueError(
                "Recovery must be VERIFYING before recording an issue"
            )

        updated = transition(current, new_status, reason)

        cursor = connection.execute(
            """
            UPDATE recovery_events
            SET status = ?, reason = ?
            WHERE event_id = ? AND status = ?
            """,
            (
                updated.status.value,
                updated.reason,
                event_id,
                current.status.value,
            ),
        )

        if cursor.rowcount != 1:
            raise ValueError("Recovery state changed concurrently")

        connection.execute(
            """
            INSERT INTO recovery_audit_logs
            (event_id, from_status, to_status, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event_id,
                current.status.value,
                updated.status.value,
                updated.reason,
                datetime.now(timezone.utc).isoformat(),
            ),
        )


        insert_recovery_alert(
            connection,
            event_id,
            updated.status,
            updated.reason,
        )

    return updated
