"""Read-only binding of downstream requests to durable history."""

import sqlite3

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)


def load_downstream_journal_context(
    *,
    connection,
    process_lock,
    request,
):
    if not isinstance(connection, sqlite3.Connection):
        raise PermissionError("Invalid database connection")

    def guard():
        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Unexpected transaction")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys disabled")

    guard()

    journal = RecoveryExecutionJournalRepository(
        connection=connection
    )

    history = tuple(journal.list_locked_operations())

    if len(history) not in (4, 5):
        raise PermissionError("Unexpected recovery history")

    current = history[-1]

    from app.models.external_service_verification import (
        ExternalServiceVerificationRequest,
    )

    intent_context = (
        current.status is JournalStatus.INTENT_RECORDED
        and current.revision == 0
    )

    external_dispatch_context = (
        len(history) == 5
        and type(request) is ExternalServiceVerificationRequest
        and current.operation.stage.value == "EXTERNAL_SERVICE"
        and current.status is JournalStatus.DISPATCHING
        and current.revision == 1
    )

    if (
        not (intent_context or external_dispatch_context)
        or current.operation.operation_id != request.operation_id
        or current.operation.event_id != request.event_id
        or current.operation.incident_id != request.incident_id
    ):
        raise PermissionError("Current operation mismatch")

    expected_stages = (
        "PRIMARY_FENCING",
        "CNPG_PROMOTION",
        "POSTGRES_WRITE",
        "CLOUDFLARE_DNS",
        "EXTERNAL_SERVICE",
    )[:len(history)]

    if tuple(
        entry.operation.stage.value
        for entry in history
    ) != expected_stages:
        raise PermissionError("Unexpected stage ordering")

    if (
        history[0].status is not JournalStatus.MANUAL_ATTESTED
        or history[0].revision != 1
    ):
        raise PermissionError("Manual fencing required")

    for index, entry in enumerate(history):
        operation = entry.operation

        if (
            operation.event_id != request.event_id
            or operation.incident_id != request.incident_id
            or operation.attempt_id != current.operation.attempt_id
            or operation.lock_acquired_at
                != current.operation.lock_acquired_at
        ):
            raise PermissionError("Recovery context mismatch")

        if index:
            if operation.predecessor_operation_ids != tuple(
                item.operation.operation_id
                for item in history[:index]
            ):
                raise PermissionError("Predecessor chain mismatch")

        if 0 < index < len(history) - 1:
            if (
                entry.status is not JournalStatus.VERIFIED
                or entry.revision != 3
            ):
                raise PermissionError(
                    "Predecessor not verified"
                )

    expected_ids = {
        "fencing_operation_id": history[0].operation.operation_id,
        "promotion_operation_id": history[1].operation.operation_id,
        "write_operation_id": history[2].operation.operation_id,
    }

    if len(history) == 5:
        expected_ids["dns_operation_id"] = (
            history[3].operation.operation_id
        )

    for field, expected in expected_ids.items():
        if getattr(request, field, None) != expected:
            raise PermissionError("Request predecessor mismatch")

    guard()

    repository = RecoveryStageEvidenceRepository(
        connection=connection,
        process_lock=process_lock,
    )

    predecessors = history[:-1]

    evidence = tuple(
        repository.load(entry.operation.operation_id)
        for entry in predecessors
    )

    validated = repository.assert_durable_predecessors(
        predecessors=predecessors,
        evidence=evidence,
    )

    if validated != evidence:
        raise PermissionError(
            "Durable predecessor evidence changed"
        )

    manual = validated[0]

    if (
        manual.operation != history[0].operation
        or manual.authority != "ADMINISTRATOR_ATTESTATION"
        or manual.independently_verified is not False
        or manual.aws_checks_complete is not True
        or manual.historical_wal_satisfied is not True
        or manual.execution_authorized is not False
        or manual.promotion_authorized is not False
    ):
        raise PermissionError("Invalid manual fencing evidence")

    write = validated[2]

    if (
        write.request.operation_id
            != expected_ids["write_operation_id"]
        or write.request.event_id != request.event_id
        or write.request.incident_id != request.incident_id
        or write.observation.status.value != "VERIFIED"
    ):
        raise PermissionError("Invalid PostgreSQL evidence")

    guard()

    if tuple(journal.list_locked_operations()) != history:
        raise PermissionError("Journal changed during observation")

    return {
        "history": history,
        "attempt_id": current.operation.attempt_id,
        "lock_acquired_at": current.operation.lock_acquired_at,
        "manual_fencing_operation_id": expected_ids[
            "fencing_operation_id"
        ],
        "write_operation_id": expected_ids[
            "write_operation_id"
        ],
        "manual_fencing_evidence": manual,
        "postgres_write_evidence": write,
        "durable_predecessor_evidence": validated,
        "journal_chain_matched": True,
        "durable_evidence_verified": True,
        "live_database_write_verified": False,
        "independently_verified": False,
        "execution_authorized": False,
    }
