"""Isolated pre-fencing evidence and intent composition.

This service records an intent only. It does not grant
execution authority or perform infrastructure mutations.
"""

from datetime import datetime, timezone
from uuid import UUID, uuid4

from app.services.postgres_prefencing_trust import (
    PreFencingTrustService,
)

from app.services.postgres_atomic_fencing_intent import (
    AtomicFencingIntentService,
    FencingRequest,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)


class PreFencingIntentService:

    def __init__(
        self,
        *,
        connection,
        process_lock,
        max_baseline_age_seconds,
    ):
        self._process_lock = process_lock

        self._preparation = PreFencingTrustService(
            connection=connection,
            process_lock=process_lock,
            max_baseline_age_seconds=(
                max_baseline_age_seconds
            ),
        )

        self._atomic = AtomicFencingIntentService(
            connection=connection,
            process_lock=process_lock,
        )

    def record_intent(
        self,
        *,
        event_id,
        incident_id,
        lock_acquired_at,
        baseline_id,
        fencing_target_id,
        cluster_uid,
        database_target_id,
        onprem,
        operation_id=None,
        attempt_id=None,
    ):
        self._process_lock.assert_owned()

        if operation_id is None and attempt_id is None:
            operation_id = str(uuid4())
            attempt_id = str(uuid4())

        for identity in (operation_id, attempt_id):
            if type(identity) is not str:
                raise ValueError(
                    "Both execution identities are required"
                )

            try:
                parsed = UUID(identity)
            except (ValueError, AttributeError) as exc:
                raise ValueError(
                    "Invalid execution identity"
                ) from exc

            if (
                str(parsed) != identity
                or parsed.version != 4
            ):
                raise ValueError(
                    "Canonical UUID4 identity required"
                )

        if operation_id == attempt_id:
            raise ValueError(
                "Execution identities must be distinct"
            )

        evidence = (
            self._preparation.prepare_evidence(
                event_id=event_id,
                incident_id=incident_id,
                attempt_id=attempt_id,
                fencing_operation_id=operation_id,
                lock_acquired_at=lock_acquired_at,
                baseline_id=baseline_id,
                fencing_target_id=fencing_target_id,
                cluster_uid=cluster_uid,
                database_target_id=database_target_id,
                onprem=onprem,
            )
        )

        self._process_lock.assert_owned()

        request = FencingRequest(
            event_id=event_id,
            incident_id=incident_id,
            operation_id=operation_id,
            target_id=fencing_target_id,
            requested_at=datetime.now(timezone.utc),
        )

        entry = self._atomic.record(
            request=request,
            evidence=evidence,
        )

        if (
            entry.status
                is not JournalStatus.INTENT_RECORDED
            or entry.revision != 0
            or entry.operation.operation_id
                != operation_id
            or entry.operation.attempt_id
                != attempt_id
            or entry.operation.event_id
                != event_id
            or entry.operation.incident_id
                != incident_id
            or entry.operation.lock_acquired_at
                != lock_acquired_at
        ):
            raise RuntimeError(
                "Committed fencing intent mismatch; "
                "reconciliation required"
            )

        self._process_lock.assert_owned()

        return entry
