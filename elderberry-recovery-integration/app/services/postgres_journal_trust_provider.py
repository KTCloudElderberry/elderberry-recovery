"""Resolve PostgreSQL identity from durable recovery evidence.

This provider performs local evidence reads only.
It does not authorize dispatch, retry, promotion,
database writes, finalization or lock release.
"""

from datetime import datetime, timezone

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.recovery_execution_journal import (
    JournalOperation,
    JournalEntry,
    JournalStatus,
    RecoveryExecutionStage,
)

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
    build_journal_operation,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)


VERIFIED_HISTORY = (
    JournalStatus.INTENT_RECORDED,
    JournalStatus.DISPATCHING,
    JournalStatus.RESULT_RECORDED,
    JournalStatus.VERIFIED,
)

ACTIVE_WRITE_STATUSES = {
    JournalStatus.DISPATCHING: 1,
    JournalStatus.RESULT_RECORDED: 2,
}


class JournalPostgresTrustProvider:
    def __init__(self, *, connection, process_lock):
        self._connection = connection
        self._process_lock = process_lock

        self._trust = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

        self._journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

    def _guard(self):
        self._trust._guard()

        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise RuntimeError(
                "Idle trust provider connection required"
            )

        if self._connection.execute(
            """
            SELECT name
            FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone() is not None:
            raise PermissionError(
                "Temporary schema objects prohibited"
            )

    @staticmethod
    def _assert_verified_history(history, latest):
        if (
            type(history) is not tuple
            or type(latest) is not JournalEntry
            or len(history) != 4
            or tuple(
                entry.revision for entry in history
            ) != (0, 1, 2, 3)
            or tuple(
                entry.status for entry in history
            ) != VERIFIED_HISTORY
            or history[-1] != latest
            or any(
                entry.operation != latest.operation
                for entry in history
            )
        ):
            raise PermissionError(
                "Complete verified predecessor required"
            )

        if (
            not latest.executor
            or not latest.verifier
            or latest.executor == latest.verifier
            or latest.executor.startswith("internal:")
            or latest.verifier.startswith("internal:")
            or not latest.execution_evidence_reference
            or not latest.verification_evidence_reference
            or latest.execution_evidence_reference
                == latest.verification_evidence_reference
            or latest.execution_completed_at is None
            or latest.verified_at is None
        ):
            raise PermissionError(
                "Independent predecessor evidence required"
            )

        if not (
            latest.operation.requested_at
            <= history[0].recorded_at
            <= history[1].recorded_at
            <= latest.execution_completed_at
            <= history[2].recorded_at
            <= latest.verified_at
            <= latest.recorded_at
            <= datetime.now(timezone.utc)
        ):
            raise PermissionError(
                "Invalid predecessor chronology"
            )

    @staticmethod
    def _assert_same_context(operation, predecessor):
        for name in (
            "event_id",
            "incident_id",
            "attempt_id",
            "lock_acquired_at",
        ):
            if (
                getattr(operation, name)
                != getattr(predecessor, name)
            ):
                raise PermissionError(
                    "Predecessor recovery context mismatch"
                )

    @staticmethod
    def _assert_promotion_target(request, promotion):
        for name in (
            "kubernetes_cluster_id",
            "namespace",
            "cluster_name",
            "cluster_uid",
        ):
            if (
                not hasattr(promotion, name)
                or getattr(request, name)
                    != getattr(promotion, name)
            ):
                raise PermissionError(
                    "Promotion target identity mismatch"
                )

    def _restore(self, operation):
        stored, payload = (
            self._journal.load_durable_request(
                operation_id=operation.operation_id,
            )
        )

        if stored != operation:
            raise PermissionError(
                "Durable operation changed"
            )

        return restore_journal_request(
            operation=stored,
            request_json=payload,
        )

    def resolve(self, *, request):
        return self._resolve_identity(
            request=request,
            safety_only=False,
        )

    def resolve_for_safety(self, *, request):
        """Read durable identity before dispatch.

        Does not authorize dispatch or database writes.
        """
        return self._resolve_identity(
            request=request,
            safety_only=True,
        )

    def _resolve_identity(self, *, request, safety_only):
        self._guard()

        if type(safety_only) is not bool:
            raise TypeError("Exact trust phase required")

        allowed_statuses = (
            {JournalStatus.INTENT_RECORDED: 0}
            if safety_only
            else ACTIVE_WRITE_STATUSES
        )

        if type(request) is not PostgresWriteRequest:
            raise TypeError(
                "Exact PostgreSQL write request required"
            )

        entries = self._journal.list_locked_operations()

        if (
            len(entries) != 3
            or tuple(
                entry.operation.stage
                for entry in entries
            ) != (
                RecoveryExecutionStage.PRIMARY_FENCING,
                RecoveryExecutionStage.CNPG_PROMOTION,
                RecoveryExecutionStage.POSTGRES_WRITE,
            )
        ):
            raise PermissionError(
                "Active PostgreSQL stage required"
            )

        fencing, promotion, current = entries

        operation = current.operation

        if (
            current.status not in allowed_statuses
            or current.revision
                != allowed_statuses[current.status]
            or operation.operation_id
                != request.operation_id
        ):
            raise PermissionError(
                "Invalid PostgreSQL trust stage"
            )

        rebuilt = build_journal_operation(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if rebuilt != operation:
            raise PermissionError(
                "PostgreSQL request identity mismatch"
            )

        restored = restore_runtime_context(
            connection=self._connection,
            process_lock=self._process_lock,
            entry=current,
        )

        if restored.request != request:
            raise PermissionError(
                "Active durable request mismatch"
            )

        if (
            operation.predecessor_operation_ids
            != (
                fencing.operation.operation_id,
                promotion.operation.operation_id,
            )
            or request.fencing_operation_id
                != fencing.operation.operation_id
            or request.promotion_operation_id
                != promotion.operation.operation_id
        ):
            raise PermissionError(
                "PostgreSQL predecessor identity mismatch"
            )

        histories = []

        for predecessor in (fencing, promotion):
            self._assert_same_context(
                operation,
                predecessor.operation,
            )

            history = self._journal.get_history(
                predecessor.operation.operation_id
            )

            if (
                predecessor == fencing
                and predecessor.status
                    is JournalStatus.MANUAL_ATTESTED
            ):
                from app.services.recovery_predecessor_status import (
                    load_completed_predecessor,
                )

                if (
                    len(history) != 2
                    or history[-1] != predecessor
                    or history[0].operation
                        != predecessor.operation
                    or history[0].status
                        is not JournalStatus.INTENT_RECORDED
                    or history[0].revision != 0
                ):
                    raise PermissionError(
                        "Invalid manual fencing history"
                    )

                load_completed_predecessor(
                    connection=self._connection,
                    process_lock=self._process_lock,
                    entry=predecessor,
                )
            else:
                self._assert_verified_history(
                    history,
                    predecessor,
                )

            histories.append(history)

        fencing_request = self._restore(
            fencing.operation
        )

        promotion_request = self._restore(
            promotion.operation
        )

        if (
            fencing_request.operation_id
                != request.fencing_operation_id
            or promotion_request.operation_id
                != request.promotion_operation_id
        ):
            raise PermissionError(
                "Durable predecessor request mismatch"
            )

        self._assert_promotion_target(
            request,
            promotion_request,
        )

        if not (
            fencing.recorded_at
            <= promotion.operation.requested_at
            <= promotion.recorded_at
            <= operation.requested_at
            <= current.recorded_at
            <= datetime.now(timezone.utc)
        ):
            raise PermissionError(
                "Invalid recovery stage chronology"
            )

        if fencing.status is JournalStatus.MANUAL_ATTESTED:
            from app.services.manual_fencing_predecessor import (
                load_manual_fencing_predecessor,
            )
            from app.db.postgres_lineage_repository import (
                PostgresLineageRepository,
            )
            from app.models.postgres_trust_evidence import (
                validate_system_identifier,
            )

            context = {
                "connection": self._connection,
                "process_lock": self._process_lock,
                "request": request,
                "attempt_id": operation.attempt_id,
                "lock_acquired_at": operation.lock_acquired_at,
            }

            manual = load_manual_fencing_predecessor(
                **context
            )

            if (
                manual.operation != fencing.operation
                or manual.authority
                    != "ADMINISTRATOR_ATTESTATION"
                or manual.independently_verified is not False
                or manual.aws_checks_complete is not True
                or manual.historical_wal_satisfied is not True
            ):
                raise PermissionError(
                    "Manual PostgreSQL trust context mismatch"
                )

            repository = PostgresLineageRepository(
                connection=self._connection,
                process_lock=self._process_lock,
            )

            baseline_context = {
                "baseline_id": manual.baseline_id,
                "fencing_target_id": fencing_request.target_id,
                "cluster_uid": request.cluster_uid,
                "database_target_id": request.database_target_id,
            }

            baseline = repository.load(**baseline_context)

            if (
                datetime.fromisoformat(baseline.recorded_at)
                    > manual.confirmed_at
                or baseline.primary_wal_lsn is None
                or baseline.standby_receive_lsn is None
                or baseline.standby_replay_lsn is None
                or baseline.wal_timeline is None
            ):
                raise PermissionError(
                    "Invalid manual PostgreSQL lineage baseline"
                )

            identity = baseline.system_identifier
            validate_system_identifier(identity)

            if repository.load(**baseline_context) != baseline:
                raise PermissionError(
                    "PostgreSQL lineage baseline changed"
                )

            if load_manual_fencing_predecessor(**context) != manual:
                raise PermissionError(
                    "Manual fencing predecessor changed"
                )

            self._process_lock.assert_owned()

        else:
            identity = self._trust.resolve(
                fencing_operation_id=(
                    fencing.operation.operation_id
                ),
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                cluster_uid=request.cluster_uid,
                database_target_id=request.database_target_id,
                fencing_requested_at=(
                    fencing.operation.requested_at
                ),
            )

        if self._journal.list_locked_operations() != entries:
            raise PermissionError(
                "Recovery journal changed during trust read"
            )

        for predecessor, history in zip(
            (fencing, promotion),
            histories,
        ):
            if self._journal.get_history(
                predecessor.operation.operation_id
            ) != history:
                raise PermissionError(
                    "Predecessor history changed"
                )

        confirmed = restore_runtime_context(
            connection=self._connection,
            process_lock=self._process_lock,
            entry=current,
        )

        if confirmed.request != request:
            raise PermissionError(
                "PostgreSQL request changed"
            )

        self._guard()

        return identity

    def __call__(self, *, operation, submitted):
        """Adapter for the existing verification factory."""

        self._guard()

        if (
            type(operation) is not JournalOperation
            or type(submitted) is not JournalEntry
            or submitted.operation != operation
            or operation.stage is not
                RecoveryExecutionStage.POSTGRES_WRITE
            or submitted.status is not
                JournalStatus.RESULT_RECORDED
            or submitted.revision != 2
        ):
            raise PermissionError(
                "Durable PostgreSQL result required"
            )

        if self._journal.get_latest(
            operation.operation_id
        ) != submitted:
            raise PermissionError(
                "PostgreSQL result revision changed"
            )

        request = self._restore(operation)

        identity = self.resolve(request=request)

        if self._journal.get_latest(
            operation.operation_id
        ) != submitted:
            raise PermissionError(
                "PostgreSQL result changed during trust read"
            )

        self._guard()

        return identity
