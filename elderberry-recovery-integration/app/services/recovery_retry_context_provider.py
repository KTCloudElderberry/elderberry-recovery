"""Collect fresh execution context for an explicitly approved retry."""

from datetime import datetime, timezone

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)


class RetryExecutionContextProvider:

    def __init__(
        self,
        *,
        approval_provider,
        safety_provider,
        confirmations,
        lineage_target,
    ):
        if not callable(approval_provider):
            raise TypeError("Approval provider required")

        if not callable(getattr(safety_provider, "collect", None)):
            raise TypeError("Safety provider required")

        required = {
            "write_block_confirmed",
            "replacement_prevention_confirmed",
            "alternative_compute_isolated",
            "continued_fencing_confirmed",
        }

        if (
            type(confirmations) is not dict
            or set(confirmations) != required
            or any(value is not True
                   for value in confirmations.values())
        ):
            raise PermissionError(
                "Explicit persistent fencing confirmations required"
            )

        required_target = {
            "fencing_target_id",
            "cluster_uid",
            "database_target_id",
        }

        if (
            type(lineage_target) is not dict
            or set(lineage_target) != required_target
            or any(
                not isinstance(value, str)
                or not value.strip()
                for value in lineage_target.values()
            )
        ):
            raise PermissionError(
                "Exact lineage target required"
            )

        self.lineage_target = dict(lineage_target)

        self.approval_provider = approval_provider
        self.safety_provider = safety_provider
        self.confirmations = dict(confirmations)

    def __call__(
        self,
        *,
        connection,
        process_lock,
        event_id,
        incident_id,
        lock_acquired_at,
    ):
        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        approved = self.approval_provider(
            connection=connection,
            process_lock=process_lock,
            event_id=event_id,
            incident_id=incident_id,
            lock_acquired_at=lock_acquired_at,
        )

        if approved is None:
            return None

        approval = approved["approval"]

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        def require_context():
            rows = connection.execute("""
                SELECT b.baseline_id
                FROM main.manual_fencing_baseline_bindings b
                JOIN main.recovery_events e
                  ON e.event_id = b.event_id
                 AND e.incident_id = b.incident_id
                JOIN main.recovery_execution_locks l
                  ON l.event_id = e.event_id
                 AND l.acquired_at = b.lock_acquired_at
                WHERE e.event_id = ?
                  AND e.incident_id = ?
                  AND e.status = 'HOLD'
                  AND e.incident_status = 'OPEN'
                  AND e.failure_type = 'SITE_OUTAGE'
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                  AND l.acquired_at = ?
            """, (
                event_id,
                incident_id,
                lock_acquired_at,
            )).fetchall()

            if len(rows) != 1:
                raise PermissionError(
                    "Retry baseline context unavailable"
                )

            return rows[0][0]

        baseline_id = require_context()

        repository = PostgresLineageRepository(
            connection=connection,
            process_lock=process_lock,
        )

        baseline = repository.load(
            baseline_id=baseline_id,
            **self.lineage_target,
        )

        if baseline.baseline_id != baseline_id:
            raise PermissionError("Retry baseline mismatch")

        started_at = datetime.now(timezone.utc)

        observed = self.safety_provider.collect(
            incident_id
        )

        completed_at = datetime.now(timezone.utc)

        if not 0 <= (
            completed_at - started_at
        ).total_seconds() <= 30:
            raise PermissionError(
                "Safety evidence collection expired"
            )

        if observed.incident_id != incident_id:
            raise PermissionError(
                "Safety incident mismatch"
            )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected transaction")

        if require_context() != baseline_id:
            raise PermissionError(
                "Retry baseline context changed"
            )

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        return {
            **approved,
            "execution_context": {
                "confirmations": dict(self.confirmations),
                "baseline": baseline,
                "safety_observation": observed,
                "safety_started_at": started_at,
            },
        }
