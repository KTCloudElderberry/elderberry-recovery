from app.db.recovery_retry_approval_repository import (
    require_transaction,
    load_retry_approval,
)
from app.models.recovery_retry_approval import (
    require_uuid,
    require_timestamp,
)
from app.services.recovery_retry_candidate import (
    validate_retry_candidate,
)


def install_consumption_schema(connection):
    require_transaction(connection)

    statements = (
        """
        CREATE TABLE IF NOT EXISTS
        main.recovery_retry_consumptions (
            approval_id TEXT PRIMARY KEY NOT NULL,
            previous_operation_id TEXT NOT NULL UNIQUE,
            new_attempt_id TEXT NOT NULL UNIQUE,
            consumed_at TEXT NOT NULL,
            FOREIGN KEY (approval_id)
                REFERENCES recovery_retry_approvals(
                    approval_id
                )
        )
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_consumptions_no_update
        BEFORE UPDATE ON recovery_retry_consumptions
        BEGIN
            SELECT RAISE(
                ABORT, 'Immutable retry consumption'
            );
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_consumptions_no_delete
        BEFORE DELETE ON recovery_retry_consumptions
        BEGIN
            SELECT RAISE(
                ABORT, 'Immutable retry consumption'
            );
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_consumptions_no_replace
        BEFORE INSERT ON recovery_retry_consumptions
        WHEN EXISTS (
            SELECT 1
            FROM recovery_retry_consumptions
            WHERE approval_id = NEW.approval_id
               OR previous_operation_id =
                  NEW.previous_operation_id
               OR new_attempt_id = NEW.new_attempt_id
        )
        BEGIN
            SELECT RAISE(
                ABORT, 'Duplicate retry consumption'
            );
        END
        """,
    )

    for statement in statements:
        connection.execute(statement)


def record_retry_consumption(
    *,
    connection,
    approval_id,
    new_attempt_id,
    now,
):
    require_transaction(connection)

    require_uuid(approval_id)
    require_uuid(new_attempt_id)
    require_timestamp(now)

    approval = load_retry_approval(
        connection=connection,
        approval_id=approval_id,
    )

    approval.require_fresh(now=now)

    validate_retry_candidate(
        connection=connection,
        approval=approval,
        now=now,
    )

    if new_attempt_id in (
        approval.approval_id,
        approval.event_id,
        approval.incident_id,
        approval.previous_attempt_id,
        approval.previous_operation_id,
    ):
        raise PermissionError(
            "Conflicting attempt identity"
        )

    existing = connection.execute("""
        SELECT COUNT(*)
        FROM main.recovery_execution_operations
        WHERE attempt_id = ?
    """, (new_attempt_id,)).fetchone()[0]

    if existing:
        raise PermissionError("Attempt already exists")

    install_consumption_schema(connection)

    connection.execute("""
        INSERT INTO main.recovery_retry_consumptions (
            approval_id,
            previous_operation_id,
            new_attempt_id,
            consumed_at
        )
        VALUES (?, ?, ?, ?)
    """, (
        approval.approval_id,
        approval.previous_operation_id,
        new_attempt_id,
        now.isoformat(),
    ))

    return {
        "approval_id": approval.approval_id,
        "new_attempt_id": new_attempt_id,
        "consumption_recorded": True,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
