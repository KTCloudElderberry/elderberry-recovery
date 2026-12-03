"""Connect live standby observation to pre-fencing intent."""

from app.services.postgres_prefencing_intent import PreFencingIntentService

from app.services.postgres_verifier import (
    observe_live_replication,
)


def record_live_fencing_intent(
    *,
    connection,
    process_lock,
    max_baseline_age_seconds,
    event_id,
    incident_id,
    lock_acquired_at,
    baseline_id,
    fencing_target_id,
    cluster_uid,
    database_target_id,
    operation_id=None,
    attempt_id=None,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Idle database required")

    service = PreFencingIntentService(
        connection=connection,
        process_lock=process_lock,
        max_baseline_age_seconds=max_baseline_age_seconds,
    )

    onprem = observe_live_replication("onprem")

    process_lock.assert_owned()

    return service.record_intent(
        event_id=event_id,
        incident_id=incident_id,
        lock_acquired_at=lock_acquired_at,
        baseline_id=baseline_id,
        fencing_target_id=fencing_target_id,
        cluster_uid=cluster_uid,
        database_target_id=database_target_id,
        onprem=onprem,
        operation_id=operation_id,
        attempt_id=attempt_id,
    )
