"""Incident-specific manual recovery reconciliation."""

import sqlite3
from datetime import datetime, timezone

from app.core.recovery_process_lock import RecoveryProcessLock
from app.models.incident import IncidentCloseRequest
from app.db.incident_repository import IncidentLifecycleConflict

EVENT = "00000000-0000-4000-8000-000000000123"
INCIDENT = "00000000-0000-4000-8000-000000000131"
LOCK_TIME = "2026-12-01T03:42:28.897764+00:00"

FENCING = "00000000-0000-4000-8000-000000000128"
PROMOTION = "00000000-0000-4000-8000-000000000127"


def require(condition, message):
    if not condition:
        raise IncidentLifecycleConflict(message)


def close_manual_recovery(
    *,
    connection,
    process_lock,
    request,
    manual_recovery_confirmed,
    isolated_test=False,
    production_closure=False,
    administrator_api_key=None,
    persistent_fencing_confirmed=False,
):
    """Validate and reconcile the known manually recovered incident."""

    require(
        (
            isolated_test is True
            and production_closure is False
        ) or (
            isolated_test is False
            and production_closure is True
        ),
        "Exactly one closure mode required",
    )

    require(
        type(connection) is sqlite3.Connection,
        "SQLite connection required",
    )

    from pathlib import Path

    production = (
        Path.home()
        / "elderberry-recovery-integration"
        / "runtime"
        / "integration-recovery.db"
    ).resolve()

    paths = [
        row[2]
        for row in connection.execute(
            "PRAGMA database_list"
        )
        if row[1] == "main"
    ]

    require(
        len(paths) == 1 and bool(paths[0]),
        "Persistent database required",
    )

    actual = Path(paths[0]).resolve()

    if isolated_test:
        require(
            actual != production
            and not actual.samefile(production),
            "Production database forbidden in isolated mode",
        )
    else:
        require(
            actual == production
            and actual.samefile(production),
            "Verified production database required",
        )

        from app.core.admin_auth import require_admin_api_key
        from app.core.admin_mutation_guard import (
            require_admin_mutations_enabled,
        )

        actor = require_admin_api_key(
            administrator_api_key
        )

        require_admin_mutations_enabled(actor)

        require(
            type(request) is IncidentCloseRequest
            and request.actor == actor,
            "Administrator identity mismatch",
        )

        require(
            persistent_fencing_confirmed is True,
            "Persistent fencing confirmation required",
        )

    require(
        type(connection) is sqlite3.Connection,
        "SQLite connection required",
    )

    require(
        type(process_lock) is RecoveryProcessLock,
        "Process lock required",
    )

    require(
        type(request) is IncidentCloseRequest,
        "Validated administrator request required",
    )

    require(
        manual_recovery_confirmed is True,
        "Manual recovery confirmation required",
    )

    process_lock.assert_owned()

    require(
        not connection.in_transaction,
        "Idle connection required",
    )

    require(
        connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] == 1,
        "Foreign keys required",
    )

    connection.execute("BEGIN IMMEDIATE")

    try:
        event = connection.execute("""
            SELECT incident_id, failure_type,
                   status, incident_status, reason
            FROM recovery_events
            WHERE event_id = ?
        """, (EVENT,)).fetchone()

        require(
            event is not None and tuple(event) == (
                INCIDENT,
                "SITE_OUTAGE",
                "HOLD",
                "OPEN",
                "SUCCESSOR_EXECUTION_REVIEW_REQUIRED",
            ),
            "Unexpected incident state",
        )

        locks = connection.execute("""
            SELECT lock_name, event_id, acquired_at
            FROM recovery_execution_locks
        """).fetchall()

        require(
            [tuple(row) for row in locks] == [
                ("GLOBAL_RECOVERY", EVENT, LOCK_TIME)
            ],
            "Unexpected lock ownership",
        )

        operations = connection.execute("""
            SELECT operation_id, stage,
                   event_id, incident_id,
                   lock_acquired_at, attempt_id
            FROM recovery_execution_operations
            WHERE event_id = ? OR incident_id = ?
        """, (EVENT, INCIDENT)).fetchall()

        require(
            len(operations) == 2,
            "Unexpected operation count",
        )

        require(
            {
                (row[0], row[1])
                for row in operations
            } == {
                (FENCING, "PRIMARY_FENCING"),
                (PROMOTION, "CNPG_PROMOTION"),
            },
            "Unexpected operation identity",
        )

        require(
            all(
                tuple(row[2:5]) == (
                    EVENT, INCIDENT, LOCK_TIME
                )
                for row in operations
            ),
            "Operation ownership mismatch",
        )

        require(
            len({row[5] for row in operations}) == 1,
            "Attempt mismatch",
        )

        journal = connection.execute("""
            SELECT operation_id, revision, status
            FROM recovery_execution_journal
            WHERE operation_id IN (?, ?)
        """, (FENCING, PROMOTION)).fetchall()

        require(
            {tuple(row) for row in journal} == {
                (FENCING, 0, "INTENT_RECORDED"),
                (FENCING, 1, "MANUAL_ATTESTED"),
                (PROMOTION, 0, "INTENT_RECORDED"),
            },
            "Unexpected journal state",
        )

        require(
            not connection.execute(
                "PRAGMA foreign_key_check"
            ).fetchall(),
            "Foreign key integrity failure",
        )

        if production_closure:
            attestations = connection.execute(
                '''
                SELECT baseline_id, fencing_mode,
                       write_block_confirmed,
                       replacement_prevention_confirmed,
                       alternative_compute_isolated,
                       continued_fencing_confirmed,
                       independently_verified
                FROM administrator_persistent_fencing_attestations
                WHERE event_id = ?
                ''',
                (EVENT,),
            ).fetchall()

            require(
                [tuple(row) for row in attestations] == [
                    (
                        "00000000-0000-4000-8000-000000000126",
                        "AWS_COMPUTE",
                        1, 1, 1, 1, 0,
                    )
                ],
                "Unexpected persistent fencing attestation",
            )

        now = datetime.now(timezone.utc).isoformat()

        reason = (
            "MANUAL_RECOVERY_RECONCILIATION: "
            + request.reason
        )

        process_lock.assert_owned()

        cursor = connection.execute("""
            UPDATE recovery_events
            SET incident_status = 'CLOSED',
                closed_at = ?,
                closed_by = ?,
                close_reason = ?
            WHERE event_id = ?
              AND incident_id = ?
              AND status = 'HOLD'
              AND incident_status = 'OPEN'
        """, (
            now, request.actor, reason,
            EVENT, INCIDENT,
        ))

        require(
            cursor.rowcount == 1,
            "Incident closure conflict",
        )

        connection.execute("""
            INSERT INTO incident_lifecycle_audit_logs
            (event_id, from_status, to_status,
             actor, reason, created_at)
            VALUES (?, 'OPEN', 'CLOSED', ?, ?, ?)
        """, (EVENT, request.actor, reason, now))

        cursor = connection.execute("""
            DELETE FROM recovery_execution_locks
            WHERE lock_name = 'GLOBAL_RECOVERY'
              AND event_id = ?
              AND acquired_at = ?
        """, (EVENT, LOCK_TIME))

        require(
            cursor.rowcount == 1,
            "Lock release conflict",
        )

        process_lock.assert_owned()
        connection.commit()

        return {
            "incident_status": "CLOSED",
            "recovery_status": "HOLD",
            "manual_recovery": True,
            "automatic_recovery_completed": False,
            "lock_released": True,
        }

    except BaseException:
        connection.rollback()
        raise
