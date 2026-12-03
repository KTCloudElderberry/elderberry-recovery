"""Build manual fencing journal evidence from durable records."""

from datetime import datetime, timezone

from app.models.manual_fencing_journal import (
    ManualFencingJournalEvidence,
)

from app.models.recovery_execution_journal import (
    JournalOperation,
    RecoveryExecutionStage,
)

from app.services.manual_fencing_authority import (
    assess_manual_fencing_authority,
)

from app.services.manual_fencing_attestation import (
    load_persistent_fencing_attestation,
)

from app.services.persistent_fencing_interlock import (
    load_administrator_confirmation,
    inspect_persistent_fencing_evidence,
)


def build_bound_manual_fencing_journal(
    *,
    connection,
    process_lock,
    operation, participate_in_transaction=False,
):
    process_lock.assert_owned()

    if type(operation) is not JournalOperation:
        raise TypeError("Journal operation required")

    operation = JournalOperation.model_validate(
        operation.model_dump()
    )

    if (
        operation.stage
        is not RecoveryExecutionStage.PRIMARY_FENCING
    ):
        raise RuntimeError("Primary fencing operation required")

    if type(participate_in_transaction) is not bool:
        raise TypeError("Invalid transaction ownership")

    if participate_in_transaction:
        if not connection.in_transaction:
            raise RuntimeError(
                "Active outer transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

        if connection.execute(
            "SELECT name FROM sqlite_temp_master "
            "WHERE type IN ('table', 'view', 'trigger') "
            "LIMIT 1"
        ).fetchone() is not None:
            raise PermissionError(
                "Temporary database objects prohibited"
            )

    elif connection.in_transaction:
        raise RuntimeError("Idle connection required")

    context = {
        "connection": connection,
        "process_lock": process_lock,
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
    }

    def snapshot():
        process_lock.assert_owned()

        return (
            load_administrator_confirmation(participate_in_transaction=participate_in_transaction, **context),
            load_persistent_fencing_attestation(participate_in_transaction=participate_in_transaction, **context),
            inspect_persistent_fencing_evidence(participate_in_transaction=participate_in_transaction, **context),
        )

    first = snapshot()

    confirmation, attestation, evidence = first

    decision = assess_manual_fencing_authority(
        confirmation=confirmation,
        attestation=attestation,
        evidence=evidence,
    )

    if decision.accepted is not True:
        raise PermissionError(decision.reason)

    if snapshot() != first:
        raise PermissionError("FENCING_CONTEXT_CHANGED")

    process_lock.assert_owned()

    recorded_at = datetime.now(timezone.utc)

    decision = assess_manual_fencing_authority(
        confirmation=confirmation,
        attestation=attestation,
        evidence=evidence,
        now=recorded_at,
    )

    if decision.accepted is not True:
        raise PermissionError(decision.reason)

    result = ManualFencingJournalEvidence(
        operation=operation,
        baseline_id=confirmation["baseline_id"],
        evidence_id=evidence["evidence_id"],
        authority=confirmation["authority"],
        confirmed_at=confirmation["confirmed_at"],
        observed_at=evidence["observed_at"],
        recorded_at=recorded_at,
        write_block_confirmed=(
            attestation["write_block_confirmed"]
        ),
        replacement_prevention_confirmed=(
            attestation["replacement_prevention_confirmed"]
        ),
        alternative_compute_isolated=(
            attestation["alternative_compute_isolated"]
        ),
        continued_fencing_confirmed=(
            attestation["continued_fencing_confirmed"]
        ),
        aws_checks_complete=(
            evidence["aws_checks_complete"]
        ),
        historical_wal_satisfied=(
            evidence["historical_conditions_satisfied"]
        ),
        independently_verified=(
            attestation["independently_verified"]
        ),
    )

    process_lock.assert_owned()

    return result
