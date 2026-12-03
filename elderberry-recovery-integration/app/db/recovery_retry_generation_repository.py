from datetime import datetime

from app.db.recovery_retry_approval_repository import (
    require_transaction,
    load_retry_approval,
)

from app.models.recovery_retry_approval import (
    require_uuid,
    require_timestamp,
)


def install_generation_schema(connection):
    require_transaction(connection)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS
        main.recovery_retry_generations (
            approval_id TEXT PRIMARY KEY NOT NULL,
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            previous_lock_acquired_at TEXT NOT NULL,
            new_lock_acquired_at TEXT NOT NULL,
            new_attempt_id TEXT NOT NULL UNIQUE,
            UNIQUE (
                event_id,
                previous_lock_acquired_at
            ),
            UNIQUE (
                event_id,
                new_lock_acquired_at
            ),
            CHECK (
                previous_lock_acquired_at
                <> new_lock_acquired_at
            ),
            FOREIGN KEY (approval_id)
                REFERENCES recovery_retry_consumptions(
                    approval_id
                )
        )
    """)

    for action in ("UPDATE", "DELETE"):
        connection.execute(f"""
            CREATE TRIGGER IF NOT EXISTS
            recovery_retry_generations_no_{action.lower()}
            BEFORE {action}
            ON recovery_retry_generations
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable retry generation'
                );
            END
        """)

    connection.execute("""
        CREATE TRIGGER IF NOT EXISTS
        recovery_retry_generations_no_replace
        BEFORE INSERT ON recovery_retry_generations
        WHEN EXISTS (
            SELECT 1
            FROM recovery_retry_generations
            WHERE approval_id = NEW.approval_id
               OR new_attempt_id = NEW.new_attempt_id
               OR (
                   event_id = NEW.event_id
                   AND (
                       previous_lock_acquired_at =
                           NEW.previous_lock_acquired_at
                       OR new_lock_acquired_at =
                           NEW.new_lock_acquired_at
                   )
               )
        )
        BEGIN
            SELECT RAISE(
                ABORT, 'Duplicate retry generation'
            );
        END
    """)


def record_retry_generation(
    *,
    connection,
    approval_id,
    new_attempt_id,
    new_lock_acquired_at,
    now,
):
    require_transaction(connection)

    require_uuid(approval_id)
    require_uuid(new_attempt_id)
    require_timestamp(new_lock_acquired_at)
    require_timestamp(now)

    approval = load_retry_approval(
        connection=connection,
        approval_id=approval_id,
    )

    approval.require_fresh(now=now)

    consumption = connection.execute("""
        SELECT previous_operation_id,
               new_attempt_id,
               consumed_at
        FROM main.recovery_retry_consumptions
        WHERE approval_id = ?
    """, (approval_id,)).fetchone()

    if consumption is None:
        raise PermissionError(
            "Retry consumption required"
        )

    if tuple(consumption[:2]) != (
        approval.previous_operation_id,
        new_attempt_id,
    ):
        raise PermissionError(
            "Retry consumption mismatch"
        )

    consumed_at = datetime.fromisoformat(
        consumption[2]
    )

    previous_lock = datetime.fromisoformat(
        approval.previous_lock_acquired_at
    )

    require_timestamp(consumed_at)
    require_timestamp(previous_lock)

    if not (
        previous_lock
        < approval.approved_at
        <= consumed_at
        <= new_lock_acquired_at
        <= now
    ):
        raise PermissionError(
            "Invalid generation chronology"
        )

    locks = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchall()

    if [tuple(row) for row in locks] != [(
        approval.event_id,
        approval.previous_lock_acquired_at,
    )]:
        raise PermissionError(
            "Previous generation mismatch"
        )

    install_generation_schema(connection)

    connection.execute("""
        INSERT INTO main.recovery_retry_generations (
            approval_id,
            event_id,
            incident_id,
            previous_lock_acquired_at,
            new_lock_acquired_at,
            new_attempt_id
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """, (
        approval_id,
        approval.event_id,
        approval.incident_id,
        approval.previous_lock_acquired_at,
        new_lock_acquired_at.isoformat(),
        new_attempt_id,
    ))

    return {
        "approval_id": approval_id,
        "new_attempt_id": new_attempt_id,
        "new_lock_acquired_at":
            new_lock_acquired_at.isoformat(),
        "generation_recorded": True,
        "lock_rotated": False,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
