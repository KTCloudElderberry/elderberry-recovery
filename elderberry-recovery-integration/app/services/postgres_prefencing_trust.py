"""Compose isolated pre-fencing trust evidence.

This service does not authorize fencing, select an
authoritative baseline, or dispatch infrastructure
mutations.
"""

from datetime import datetime, timedelta, timezone

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.services.postgres_prefencing_context import (
    PreFencingContextValidator,
    _identifier,
)

from app.services.postgres_prefencing_lineage import (
    PreFencingLineageValidator,
)


class PreFencingTrustError(PermissionError):
    pass


class PreFencingTrustService:

    def __init__(
        self,
        *,
        connection,
        process_lock,
        max_baseline_age_seconds,
    ):
        self._context = PreFencingContextValidator(
            connection=connection,
            process_lock=process_lock,
        )

        self._lineage_repository = (
            PostgresLineageRepository(
                connection=connection,
                process_lock=process_lock,
            )
        )

        self._lineage = PreFencingLineageValidator(
            repository=self._lineage_repository,
            max_baseline_age_seconds=(
                max_baseline_age_seconds
            ),
        )

        self._trust = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

        self._process_lock = process_lock

    def prepare_evidence(self, *, event_id, incident_id, attempt_id, fencing_operation_id, lock_acquired_at, baseline_id, fencing_target_id, cluster_uid, database_target_id, onprem):
        _identifier(attempt_id)
        _identifier(fencing_operation_id)
        context_arguments = {'event_id': event_id, 'incident_id': incident_id, 'lock_acquired_at': lock_acquired_at}
        context = self._context.validate(**context_arguments)
        lineage = self._lineage.validate(baseline_id=baseline_id, fencing_target_id=fencing_target_id, cluster_uid=cluster_uid, database_target_id=database_target_id, lock_acquired_at=context.lock_acquired_at, onprem=onprem)
        if self._context.validate(**context_arguments) != context:
            raise PreFencingTrustError('PREFENCING_CONTEXT_CHANGED')
        now = datetime.now(timezone.utc)
        if not context.lock_acquired_at <= lineage.observed_at <= lineage.validated_at <= now:
            raise PreFencingTrustError('INVALID_TRUST_CHRONOLOGY')
        if now - lineage.observed_at > timedelta(seconds=30):
            raise PreFencingTrustError('PREFENCING_TRUST_EXPIRED')
        evidence = PostgresTrustEvidence(event_id=context.event_id, incident_id=context.incident_id, attempt_id=attempt_id, fencing_operation_id=fencing_operation_id, lock_acquired_at=context.lock_acquired_at, cluster_uid=lineage.cluster_uid, database_target_id=lineage.database_target_id, system_identifier=lineage.system_identifier, observed_at=lineage.observed_at, recorded_at=now, evidence_reference='isolated:postgres-lineage:' + lineage.baseline_id)
        self._process_lock.assert_owned()
        return evidence

    def record_attempt(self, *, event_id, incident_id, attempt_id, fencing_operation_id, lock_acquired_at, baseline_id, fencing_target_id, cluster_uid, database_target_id, onprem):
        evidence = self.prepare_evidence(event_id=event_id, incident_id=incident_id, attempt_id=attempt_id, fencing_operation_id=fencing_operation_id, lock_acquired_at=lock_acquired_at, baseline_id=baseline_id, fencing_target_id=fencing_target_id, cluster_uid=cluster_uid, database_target_id=database_target_id, onprem=onprem)
        context_arguments = {'event_id': event_id, 'incident_id': incident_id, 'lock_acquired_at': lock_acquired_at}
        context = self._context.validate(**context_arguments)
        self._trust.record(evidence=evidence)
        restored = self._trust.load(fencing_operation_id=fencing_operation_id)
        if restored != evidence:
            raise PreFencingTrustError('PREFENCING_TRUST_READBACK_MISMATCH')
        if self._context.validate(**context_arguments) != context:
            raise PreFencingTrustError('PREFENCING_CONTEXT_CHANGED_AFTER_RECORD')
        self._process_lock.assert_owned()
        return restored
