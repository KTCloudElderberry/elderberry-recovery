"""Recovery predecessor status and provenance validation."""

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
)

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)


def is_manual_fencing_entry(entry):
    return (
        type(entry) is JournalEntry
        and entry.operation.stage
            is RecoveryExecutionStage.PRIMARY_FENCING
        and entry.status
            is JournalStatus.MANUAL_ATTESTED
        and entry.revision == 1
    )


def validate_completed_predecessor(
    *,
    entry,
    manual_evidence=None,
):
    if type(entry) is not JournalEntry:
        raise TypeError("Journal entry required")

    entry = JournalEntry.model_validate(
        entry.model_dump()
    )

    if entry.status is JournalStatus.VERIFIED:
        if entry.revision != 3:
            raise PermissionError(
                "Invalid verified journal revision"
            )

        if manual_evidence is not None:
            raise PermissionError(
                "Unexpected manual fencing evidence"
            )

        return entry

    if not is_manual_fencing_entry(entry):
        raise PermissionError(
            "Completed predecessor required"
        )

    if type(manual_evidence) is not ManualFencingJournalEvidence:
        raise PermissionError(
            "Durable manual fencing evidence required"
        )

    evidence = ManualFencingJournalEvidence.model_validate(
        manual_evidence.model_dump()
    )

    if evidence.operation != entry.operation:
        raise PermissionError(
            "Manual fencing operation mismatch"
        )

    if evidence.recorded_at > entry.recorded_at:
        raise PermissionError(
            "Manual evidence chronology mismatch"
        )

    if (
        evidence.authority != "ADMINISTRATOR_ATTESTATION"
        or evidence.independently_verified is not False
        or evidence.execution_authorized is not False
        or evidence.promotion_authorized is not False
    ):
        raise PermissionError(
            "Invalid manual fencing authority"
        )

    return entry


def load_completed_predecessor(
    *,
    connection,
    process_lock,
    entry,
):
    process_lock.assert_owned()

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    if not is_manual_fencing_entry(entry):
        result = validate_completed_predecessor(
            entry=entry,
        )

        process_lock.assert_owned()
        return result

    from app.db.manual_fencing_journal_repository import (
        ManualFencingJournalRepository,
    )

    repository = ManualFencingJournalRepository(
        connection=connection,
        process_lock=process_lock,
    )

    evidence = repository.load(
        entry.operation.operation_id
    )

    repository._assert_active_binding(evidence)

    result = validate_completed_predecessor(
        entry=entry,
        manual_evidence=evidence,
    )

    if repository.load(
        entry.operation.operation_id
    ) != evidence:
        raise PermissionError(
            "Manual predecessor evidence changed"
        )

    repository._assert_active_binding(evidence)

    process_lock.assert_owned()

    return result
