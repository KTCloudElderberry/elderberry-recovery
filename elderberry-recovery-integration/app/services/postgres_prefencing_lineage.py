"""Compare durable lineage with a fresh standby observation.

This module does not select a live trust authority,
record a recovery attempt, or authorize fencing.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)

from app.services.postgres_lineage_validation import (
    _timestamp,
    _validate_observation,
)


class PreFencingLineageError(PermissionError):
    pass


@dataclass(frozen=True)
class PreFencingLineageMatch:
    baseline_id: str
    fencing_target_id: str
    cluster_uid: str
    database_target_id: str
    system_identifier: str
    lock_acquired_at: datetime
    observed_at: datetime
    validated_at: datetime


class PreFencingLineageValidator:

    def __init__(
        self,
        *,
        repository,
        max_baseline_age_seconds,
    ):
        if type(repository) is not (
            PostgresLineageRepository
        ):
            raise PreFencingLineageError(
                "INVALID_LINEAGE_REPOSITORY"
            )

        if (
            type(max_baseline_age_seconds) is not int
            or not 1 <= max_baseline_age_seconds <= 86400
        ):
            raise PreFencingLineageError(
                "INVALID_BASELINE_AGE_POLICY"
            )

        self._repository = repository

        self._max_baseline_age = timedelta(
            seconds=max_baseline_age_seconds
        )

    def validate(
        self,
        *,
        baseline_id,
        fencing_target_id,
        cluster_uid,
        database_target_id,
        lock_acquired_at,
        onprem,
    ):
        now = datetime.now(timezone.utc)

        if (
            type(lock_acquired_at) is not datetime
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset()
                != timedelta(0)
            or lock_acquired_at > now
        ):
            raise PreFencingLineageError(
                "INVALID_RECOVERY_LOCK_TIMESTAMP"
            )

        target = {
            "baseline_id": baseline_id,
            "fencing_target_id": fencing_target_id,
            "cluster_uid": cluster_uid,
            "database_target_id": database_target_id,
        }

        baseline = self._repository.load(**target)

        recorded = _timestamp(
            baseline.recorded_at
        )

        oldest_observation = min(
            _timestamp(baseline.aws_checked_at),
            _timestamp(baseline.onprem_checked_at),
        )

        if recorded >= lock_acquired_at:
            raise PreFencingLineageError(
                "BASELINE_NOT_PREINCIDENT"
            )

        if (
            now - oldest_observation
            > self._max_baseline_age
        ):
            raise PreFencingLineageError(
                "LINEAGE_BASELINE_EXPIRED"
            )

        identity, started, checked = (
            _validate_observation(
                onprem,
                site="onprem",
                standby=True,
                now=now,
            )
        )

        if started < lock_acquired_at:
            raise PreFencingLineageError(
                "OBSERVATION_PRECEDES_RECOVERY_LOCK"
            )

        if identity != baseline.system_identifier:
            raise PreFencingLineageError(
                "PREFENCING_SYSTEM_IDENTIFIER_MISMATCH"
            )

        restored = self._repository.load(**target)

        if restored != baseline:
            raise PreFencingLineageError(
                "LINEAGE_BASELINE_CHANGED"
            )

        completed = datetime.now(timezone.utc)

        if (
            completed < now
            or completed - oldest_observation
                > self._max_baseline_age
        ):
            raise PreFencingLineageError(
                "LINEAGE_VALIDATION_WINDOW_EXPIRED"
            )

        final_identity, final_started, final_checked = (
            _validate_observation(
                onprem,
                site="onprem",
                standby=True,
                now=completed,
            )
        )

        if (
            final_identity,
            final_started,
            final_checked,
        ) != (
            identity,
            started,
            checked,
        ):
            raise PreFencingLineageError(
                "OBSERVATION_CHANGED"
            )

        return PreFencingLineageMatch(
            baseline_id=baseline.baseline_id,
            fencing_target_id=baseline.fencing_target_id,
            cluster_uid=baseline.cluster_uid,
            database_target_id=(
                baseline.database_target_id
            ),
            system_identifier=identity,
            lock_acquired_at=lock_acquired_at,
            observed_at=checked,
            validated_at=completed,
        )
