"""Isolated atomic persistence of trust evidence and fencing intent.

Persistence does not authorize dispatch, promotion, or any
infrastructure mutation.
"""

from datetime import datetime, timedelta, timezone

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.models.primary_fencing import FencingRequest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
    restore_journal_request,
)

from app.services.postgres_prefencing_context import (
    PreFencingContextValidator,
)


class AtomicFencingIntentError(PermissionError):
    pass


class AtomicFencingIntentService:

    def __init__(
        self,
        *,
        connection,
        process_lock,
    ):
        self._connection = connection
        self._process_lock = process_lock

        self._trust = PostgresTrustRepository(
            connection=connection,
            process_lock=process_lock,
        )

        self._journal = (
            RecoveryExecutionJournalRepository(
                connection=connection,
            )
        )

        self._context = PreFencingContextValidator(
            connection=connection,
            process_lock=process_lock,
        )

    def record(
        self,
        *,
        request,
        evidence,
    ):
        self._trust._guard()
        self._trust._assert_schema()

        if type(request) is not FencingRequest:
            raise TypeError("Invalid fencing request")

        if type(evidence) is not PostgresTrustEvidence:
            raise TypeError("Invalid trust evidence")

        evidence = PostgresTrustEvidence.from_json(
            evidence.canonical_json()
        )

        if not evidence.evidence_reference.startswith(
            "isolated:postgres-lineage:"
        ):
            raise AtomicFencingIntentError(
                "Isolated lineage evidence required"
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=evidence.attempt_id,
            lock_acquired_at=evidence.lock_acquired_at,
        )

        if (
            operation.event_id != evidence.event_id
            or operation.incident_id != evidence.incident_id
            or operation.operation_id
                != evidence.fencing_operation_id
            or operation.attempt_id != evidence.attempt_id
            or operation.lock_acquired_at
                != evidence.lock_acquired_at
            or operation.predecessor_operation_ids
        ):
            raise AtomicFencingIntentError(
                "Fencing trust identity mismatch"
            )

        now = datetime.now(timezone.utc)

        if not (
            evidence.lock_acquired_at
            <= evidence.observed_at
            <= evidence.recorded_at
            <= operation.requested_at
            <= now
        ):
            raise AtomicFencingIntentError(
                "Fencing trust chronology mismatch"
            )

        if (
            now - evidence.observed_at
            > timedelta(seconds=30)
        ):
            raise AtomicFencingIntentError(
                "Fencing trust observation expired"
            )

        request_json = request.model_dump_json()

        restored = restore_journal_request(
            operation=operation,
            request_json=request_json,
        )

        if restored != request:
            raise AtomicFencingIntentError(
                "Fencing request readback mismatch"
            )

        context_arguments = {
            "event_id": evidence.event_id,
            "incident_id": evidence.incident_id,
            "lock_acquired_at": evidence.lock_acquired_at,
        }

        context = self._context.validate(
            **context_arguments
        )

        self._process_lock.assert_owned()

        entry = JournalEntry(
            operation=operation,
            status=JournalStatus.INTENT_RECORDED,
            revision=0,
            recorded_at=datetime.now(timezone.utc),
            reason=(
                "Atomic isolated trust and fencing intent; "
                "no dispatch authorized"
            ),
        )

        connection = self._connection

        connection.execute("BEGIN IMMEDIATE")

        try:
            self._trust._assert_transaction_context()

            # Check the actual durable event and lock
            # inside the same write transaction.
            row = connection.execute(
                """
                SELECT e.incident_id,
                       e.incident_status,
                       e.failure_type,
                       e.status,
                       l.acquired_at
                FROM main.recovery_events AS e
                JOIN main.recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = 'GLOBAL_RECOVERY'
                """,
                (evidence.event_id,),
            ).fetchone()

            if (
                row is None
                or tuple(row[:4]) != (
                    evidence.incident_id,
                    "OPEN",
                    "SITE_OUTAGE",
                    "VALIDATING",
                )
                or datetime.fromisoformat(row[4])
                    != evidence.lock_acquired_at
            ):
                raise AtomicFencingIntentError(
                    "Durable fencing context changed"
                )

            resolved = connection.execute(
                """
                SELECT 1
                FROM main.diagnosis_event_history
                WHERE recovery_event_id = ?
                  AND incident_id = ?
                  AND status = 'resolved'
                LIMIT 1
                """,
                (
                    evidence.event_id,
                    evidence.incident_id,
                ),
            ).fetchone()

            if resolved is not None:
                raise AtomicFencingIntentError(
                    "Diagnosis already resolved"
                )

            existing = connection.execute(
                """
                SELECT 1
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                LIMIT 1
                """,
                (evidence.event_id,),
            ).fetchone()

            if existing is not None:
                raise AtomicFencingIntentError(
                    "Existing execution requires reconciliation"
                )

            # Do not silently reuse a previously committed
            # trust record without a corresponding intent.
            orphan = connection.execute(
                """
                SELECT 1
                FROM main.recovery_postgres_trust_evidence
                WHERE event_id = ?
                LIMIT 1
                """,
                (evidence.event_id,),
            ).fetchone()

            if orphan is not None:
                raise AtomicFencingIntentError(
                    "Existing trust evidence requires reconciliation"
                )

            saved = self._trust._record_in_transaction(
                evidence=evidence,
            )

            if saved != evidence:
                raise AtomicFencingIntentError(
                    "Trust evidence persistence mismatch"
                )

            persisted = (
                self._journal._record_intent_in_transaction(
                    entry,
                    request_json=request_json,
                )
            )

            if persisted != entry:
                raise AtomicFencingIntentError(
                    "Journal intent persistence mismatch"
                )

            if self._trust._load_in_transaction(
                fencing_operation_id=(
                    evidence.fencing_operation_id
                )
            ) != evidence:
                raise AtomicFencingIntentError(
                    "Atomic trust readback mismatch"
                )

            if self._journal._load_history(
                operation.operation_id
            ) != (entry,):
                raise AtomicFencingIntentError(
                    "Atomic journal readback mismatch"
                )

            from app.db.recovery_request_store import (
                load_request_json,
            )

            durable_json = load_request_json(
                connection,
                operation_id=operation.operation_id,
            )

            if restore_journal_request(
                operation=operation,
                request_json=durable_json,
            ) != request:
                raise AtomicFencingIntentError(
                    "Atomic durable request mismatch"
                )

            if (
                datetime.now(timezone.utc)
                - evidence.observed_at
                > timedelta(seconds=30)
            ):
                raise AtomicFencingIntentError(
                    "Trust expired before commit"
                )

            self._trust._assert_transaction_context()
            self._process_lock.assert_owned()

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        # A failure after commit must not trigger a retry.
        # Durable records remain for reconciliation.
        self._process_lock.assert_owned()

        if self._trust.load(
            fencing_operation_id=(
                evidence.fencing_operation_id
            )
        ) != evidence:
            raise AtomicFencingIntentError(
                "Committed trust readback mismatch"
            )

        if self._journal.get_history(
            operation.operation_id
        ) != (entry,):
            raise AtomicFencingIntentError(
                "Committed journal readback mismatch"
            )

        durable_operation, durable_json = (
            self._journal.load_durable_request(
                operation_id=operation.operation_id,
            )
        )

        if (
            durable_operation != operation
            or restore_journal_request(
                operation=durable_operation,
                request_json=durable_json,
            ) != request
        ):
            raise AtomicFencingIntentError(
                "Committed request readback mismatch"
            )

        self._process_lock.assert_owned()

        return entry
