"""Read-only verification of a completed PostgreSQL write."""

from datetime import datetime, timezone
from time import monotonic

from app.services.downstream_journal_context import (
    load_downstream_journal_context,
)

from app.services.downstream_live_evidence_policy import (
    validate_bound_observation,
)

from app.services.postgres_live_readback import (
    observe_live_write_readback,
)

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)


def observe_downstream_postgres(
    *,
    connection,
    process_lock,
    request,
):
    started_at = datetime.now(timezone.utc)
    started = monotonic()

    def load_context():
        return load_downstream_journal_context(
            connection=connection,
            process_lock=process_lock,
            request=request,
        )

    context = load_context()

    manual = context["manual_fencing_evidence"]
    write = context["postgres_write_evidence"].request

    fencing_id = manual.operation.operation_id

    if write.fencing_operation_id != fencing_id:
        raise PermissionError("Fencing predecessor mismatch")

    process_lock.assert_owned()

    rows = connection.execute("""
        SELECT fencing_target_id,
               cluster_uid,
               database_target_id
        FROM main.recovery_postgres_lineage_baselines
        WHERE baseline_id = ?
    """, (manual.baseline_id,)).fetchall()

    if len(rows) != 1:
        raise PermissionError("Historical baseline missing")

    target, cluster_uid, database_target_id = rows[0]

    if (
        cluster_uid != write.cluster_uid
        or database_target_id != write.database_target_id
        or not target
    ):
        raise PermissionError("Historical baseline target mismatch")

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=process_lock,
    )

    def load_baseline():
        return repository.load(
            baseline_id=manual.baseline_id,
            fencing_target_id=target,
            cluster_uid=cluster_uid,
            database_target_id=database_target_id,
        )

    baseline = load_baseline()

    if datetime.fromisoformat(
        baseline.recorded_at
    ) > manual.confirmed_at:
        raise PermissionError("Historical baseline chronology mismatch")

    system_identifier = baseline.system_identifier

    if (
        type(system_identifier) is not str
        or not system_identifier.isascii()
        or not system_identifier.isdecimal()
        or int(system_identifier) <= 0
    ):
        raise PermissionError("Invalid historical database identity")

    process_lock.assert_owned()

    observed = observe_live_write_readback(
        request=write,
        expected_system_identifier=system_identifier,
    )

    if type(observed) is not dict:
        raise PermissionError("Invalid PostgreSQL readback")

    observed = dict(observed)

    raw_checked_at = observed.get("checked_at")

    if type(raw_checked_at) is datetime:
        checked_at_value = raw_checked_at

    elif type(raw_checked_at) is str:
        try:
            checked_at_value = datetime.fromisoformat(
                raw_checked_at
            )
        except ValueError as exc:
            raise PermissionError(
                "Invalid PostgreSQL observation timestamp"
            ) from exc

    else:
        raise PermissionError(
            "Invalid PostgreSQL observation timestamp"
        )

    if checked_at_value.utcoffset() is None:
        raise PermissionError(
            "Timezone-aware PostgreSQL timestamp required"
        )

    observed["checked_at"] = checked_at_value

    checked_at = validate_bound_observation(
        observation=observed,
        expected_identity={
            "event_id": write.event_id,
            "incident_id": write.incident_id,
            "operation_id": write.operation_id,
            "observed_operation_id": write.operation_id,
            "promotion_operation_id":
                write.promotion_operation_id,
            "fencing_operation_id":
                write.fencing_operation_id,
            "cluster_uid": write.cluster_uid,
            "primary_instance": write.primary_instance,
            "database_target_id": write.database_target_id,
            "system_identifier": system_identifier,
        },
        required_true=(
            "primary_role_confirmed",
            "read_only_transaction_confirmed",
            "probe_record_confirmed",
            "server_identity_confirmed",
        ),
        required_false=(
            "journal_verified",
            "write_authorized",
            "next_stage_authorized",
            "retry_authorized",
            "lock_release_authorized",
        ),
        started_at=started_at,
    )

    if load_baseline() != baseline:
        raise PermissionError("Historical baseline changed")

    if load_context() != context:
        raise PermissionError("Recovery history changed")

    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Unexpected transaction")

    if not 0 <= monotonic() - started <= 30:
        raise PermissionError("Readback expired")

    return {
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "operation_id": request.operation_id,
        "write_operation_id": write.operation_id,
        "checked_at": checked_at,
        "system_identifier": system_identifier,
        "primary_role_confirmed": True,
        "database_identity_confirmed": True,
        "durable_write_evidence_confirmed": True,
        "probe_readback_confirmed": True,
        "new_write_performed": False,
        "independently_verified": False,
        "execution_authorized": False,
        "next_stage_authorized": False,
    }
