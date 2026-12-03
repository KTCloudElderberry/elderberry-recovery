import sqlite3

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from app.core.admin_auth import require_admin_api_key
from app.core.admin_mutation_guard import (
    require_admin_mutations_enabled,
)
from app.core.config import load_recovery_settings
from app.services.recovery_client_factory import create_recovery_clients
from app.services.recovery_evaluation_service import evaluate_recovery_event
from app.core.safety import SafetyContext
from app.db.database import init_db
from app.db.recovery_query_repository import (
    get_recovery_event,
    get_recovery_history,
    list_recovery_events,
)
from app.db.repository import (
    RecoveryLockConflict,
    save_recovery_guarded,
)
from app.models.events import FailureEvent
from app.models.recovery import RecoveryMode, RecoveryState


router = APIRouter(
    prefix="/api/v1/recovery",
    tags=["Recovery"],
    dependencies=[Depends(require_admin_api_key)],
)


class RecoveryEvaluateRequest(BaseModel):
    event: FailureEvent
    context: SafetyContext
    mode: RecoveryMode = RecoveryMode.AUTO


def get_readiness_provider():
    """Provide readiness collection with request-scoped client cleanup."""
    settings = load_recovery_settings()

    if not settings.readiness_configured:
        yield None
        return

    try:
        lifecycle = create_recovery_clients(settings)
    except Exception:
        # Initialization failure must not authorize recovery.
        yield None
        return

    if lifecycle is None:
        yield None
        return

    with lifecycle:
        yield lifecycle.create_provider(settings)


@router.post(
    "/evaluate",
    response_model=RecoveryState,
    dependencies=[Depends(require_admin_mutations_enabled)],
)
def evaluate_recovery(
    request: RecoveryEvaluateRequest,
    readiness_provider=Depends(get_readiness_provider),
):
    state, history = evaluate_recovery_event(
        request.event,
        request.context,
        request.mode,
        readiness_provider=readiness_provider,
    )

    try:
        init_db()
        save_recovery_guarded(request.event, state, history)
    except RecoveryLockConflict as error:
        raise HTTPException(
            status_code=409,
            detail="Another recovery operation is already active",
        ) from error
    except sqlite3.IntegrityError as error:
        raise HTTPException(
            status_code=409,
            detail="Event already exists or database constraint failed",
        ) from error

    return state


@router.get("/events")
def list_recovery_events_api(limit: int = 50):
    """List recent recovery events."""
    if not 1 <= limit <= 100:
        raise HTTPException(
            status_code=422,
            detail="limit must be between 1 and 100",
        )

    init_db()
    return list_recovery_events(limit=limit)


@router.get("/{event_id}/history")
def get_recovery_history_api(event_id: str):
    """Get recovery audit history for an event."""
    init_db()

    if get_recovery_event(event_id) is None:
        raise HTTPException(
            status_code=404,
            detail="Recovery event not found",
        )

    return get_recovery_history(event_id)


@router.get("/{event_id}")
def get_recovery_event_api(event_id: str):
    """Get one recovery event."""
    init_db()
    event = get_recovery_event(event_id)

    if event is None:
        raise HTTPException(
            status_code=404,
            detail="Recovery event not found",
        )

    return event



@router.get("/{event_id}/execution")
def get_recovery_execution_api(event_id: str):
    """Administrator-only read-only execution progress."""

    from contextlib import closing

    from app.db.database import DB_PATH
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.models.recovery_execution_journal import (
        STAGE_ORDER,
        JournalStatus,
    )

    if not event_id or len(event_id) > 128:
        raise HTTPException(
            status_code=422,
            detail="Invalid event identifier",
        )

    try:
        database = DB_PATH.resolve(strict=True)

        with closing(
            sqlite3.connect(
                database.as_uri() + "?mode=ro",
                uri=True,
                timeout=5,
            )
        ) as connection:

            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA query_only=ON")

            event_query = """
                SELECT event_id, incident_id,
                       failure_type, status,
                       reason, incident_status
                FROM main.recovery_events
                WHERE event_id = ?
            """

            lock_query = """
                SELECT event_id, acquired_at
                FROM main.recovery_execution_locks
                WHERE lock_name = 'GLOBAL_RECOVERY'
                LIMIT 2
            """

            operation_query = """
                SELECT operation_id
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                ORDER BY requested_at, operation_id
                LIMIT 101
            """

            event = connection.execute(
                event_query, (event_id,)
            ).fetchone()

            if event is None:
                raise HTTPException(
                    status_code=404,
                    detail="Recovery event not found",
                )

            locks = connection.execute(
                lock_query
            ).fetchall()

            if len(locks) > 1:
                raise RuntimeError("Ambiguous recovery lock")

            owned = bool(
                locks and locks[0][0] == event_id
            )

            repository = RecoveryExecutionJournalRepository(
                connection=connection,
            )

            operations = connection.execute(
                operation_query, (event_id,)
            ).fetchall()

            if len(operations) > 100:
                raise RuntimeError("Execution history limit exceeded")

            entries = []

            for row in operations:

                entry = repository.get_latest(row[0])

                if entry is None:
                    raise RuntimeError("Missing journal entry")

                if (
                    entry.operation.operation_id != row[0]
                    or entry.operation.event_id != event_id
                    or entry.operation.incident_id != event[1]
                ):
                    raise RuntimeError("Journal identity mismatch")

                entries.append(entry)

            active = (
                repository.list_locked_operations()
                if owned else ()
            )

            active_by_stage = {
                entry.operation.stage: entry
                for entry in active
            }

            def summarize(entry):
                return {
                    "stage": entry.operation.stage.value,
                    "operation_id": entry.operation.operation_id,
                    "attempt_id": entry.operation.attempt_id,
                    "status": entry.status.value,
                    "revision": entry.revision,
                    "recorded_at": entry.recorded_at.isoformat(),
                    "verified": (
                        entry.status is JournalStatus.VERIFIED
                    ),
                }

            stages = []

            for stage in STAGE_ORDER:

                entry = active_by_stage.get(stage)

                if entry is not None:
                    stages.append(summarize(entry))
                    continue

                stages.append({
                    "stage": stage.value,
                    "status": (
                        "NOT_STARTED"
                        if owned
                        else "NO_ACTIVE_EXECUTION"
                    ),
                    "verified": False,
                    "operation_id": None,
                    "revision": None,
                    "recorded_at": None,
                })

            if (
                connection.execute(
                    event_query, (event_id,)
                ).fetchone() != event
                or connection.execute(
                    lock_query
                ).fetchall() != locks
                or connection.execute(
                    operation_query, (event_id,)
                ).fetchall() != operations
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Recovery state changed; refresh required",
                )

            for entry in entries:

                if repository.get_latest(
                    entry.operation.operation_id
                ) != entry:
                    raise HTTPException(
                        status_code=409,
                        detail="Recovery journal changed; refresh required",
                    )

            return {
                "event_id": event[0],
                "incident_id": event[1],
                "failure_type": event[2],
                "status": event[3],
                "reason": event[4],
                "incident_status": event[5],
                "global_lock_active": bool(locks),
                "global_lock_owned": owned,
                "lock_acquired_at": (
                    locks[0][1] if owned else None
                ),
                "stages": stages,
                "execution_history": [
                    summarize(entry)
                    for entry in entries
                ],
                "dispatch_authorized": False,
                "promotion_authorized": False,
                "lock_release_authorized": False,
            }

    except HTTPException:
        raise

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Recovery execution observation unavailable",
        ) from None


@router.get(
    "/{event_id}/execution/{operation_id}/diagnostic"
)
def get_recovery_execution_diagnostic_api(
    event_id: str,
    operation_id: str,
):
    """Return bounded, read-only execution journal metadata."""

    from contextlib import closing

    from app.db.database import DB_PATH
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    if (
        not event_id
        or len(event_id) > 128
        or not operation_id
        or len(operation_id) > 128
    ):
        raise HTTPException(
            status_code=422,
            detail="Invalid recovery execution identifier",
        )

    try:
        database = DB_PATH.resolve(strict=True)

        with closing(
            sqlite3.connect(
                database.as_uri() + "?mode=ro",
                uri=True,
                timeout=5,
            )
        ) as connection:

            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA query_only=ON")

            if connection.execute(
                "PRAGMA foreign_keys"
            ).fetchone()[0] != 1:
                raise RuntimeError(
                    "SQLite foreign key enforcement unavailable"
                )

            if connection.execute(
                "PRAGMA query_only"
            ).fetchone()[0] != 1:
                raise RuntimeError(
                    "SQLite query-only mode unavailable"
                )

            event_query = """
                SELECT event_id, incident_id
                FROM main.recovery_events
                WHERE event_id = ?
            """

            operation_query = """
                SELECT operation_id, event_id, incident_id,
                       attempt_id, stage
                FROM main.recovery_execution_operations
                WHERE operation_id = ?
            """

            event = connection.execute(
                event_query, (event_id,)
            ).fetchone()

            if event is None:
                raise HTTPException(
                    status_code=404,
                    detail="Recovery event not found",
                )

            operation = connection.execute(
                operation_query, (operation_id,)
            ).fetchone()

            if operation is None:
                raise HTTPException(
                    status_code=404,
                    detail="Recovery operation not found",
                )

            if (
                operation[0] != operation_id
                or operation[1] != event_id
                or operation[2] != event[1]
            ):
                raise HTTPException(
                    status_code=404,
                    detail="Recovery operation association mismatch",
                )

            repository = RecoveryExecutionJournalRepository(
                connection=connection,
            )

            entry = repository.get_latest(operation_id)

            if entry is None:
                raise HTTPException(
                    status_code=404,
                    detail="Recovery journal entry not found",
                )

            if (
                entry.operation.operation_id != operation_id
                or entry.operation.event_id != event_id
                or entry.operation.incident_id != event[1]
                or entry.operation.attempt_id != operation[3]
                or entry.operation.stage.value != operation[4]
            ):
                raise HTTPException(
                    status_code=503,
                    detail="Recovery journal identity validation failed",
                )

            if (
                connection.execute(
                    event_query, (event_id,)
                ).fetchone() != event
                or connection.execute(
                    operation_query, (operation_id,)
                ).fetchone() != operation
                or repository.get_latest(operation_id) != entry
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Recovery state changed; refresh required",
                )

            return {
                "event_id": event_id,
                "incident_id": event[1],
                "operation_id": operation_id,
                "attempt_id": entry.operation.attempt_id,
                "stage": entry.operation.stage.value,
                "status": entry.status.value,
                "revision": entry.revision,
                "recorded_at": entry.recorded_at.isoformat(),
                "outcome": (
                    entry.outcome.value
                    if entry.outcome is not None
                    else None
                ),
                "executor": None,
                "execution_completed_at": (
                    entry.execution_completed_at.isoformat()
                    if entry.execution_completed_at is not None
                    else None
                ),
                "execution_evidence_reference": (
                    None
                ),
                "reason": (
                    "Execution failed; administrator review required"
                    if entry.outcome is not None
                    and entry.outcome.value == "FAILED"
                    else "Execution outcome unknown; reconciliation required"
                    if entry.outcome is not None
                    and entry.outcome.value == "UNKNOWN"
                    else {
                        "HOLD": "Recovery operation on hold",
                        "RECONCILE_REQUIRED": "Reconciliation required",
                        "INTENT_RECORDED": "Execution intent recorded",
                        "DISPATCHING": "Execution dispatch recorded",
                        "RESULT_RECORDED": "Execution result recorded",
                        "VERIFIED": "Journal verification recorded",
                    }.get(
                        entry.status.value,
                        "Administrator review required",
                    )
                ),
                "verified": entry.status.value == "VERIFIED",
                "dispatch_authorized": False,
                "promotion_authorized": False,
                "lock_release_authorized": False,
            }

    except HTTPException:
        raise

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Recovery diagnostic observation unavailable",
        ) from None
