"""Internal state transitions for automatic recovery.

The caller supplies an existing SQLite connection and
retains exclusive process ownership.

This module does not dispatch infrastructure requests,
release recovery locks, or finalize recovery.
"""

from datetime import datetime, timezone
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.core.state_machine import transition
from app.db.repository import insert_recovery_alert
from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)
from app.models.recovery import (
    RecoveryState,
    RecoveryStatus,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    STAGE_ORDER,
)


class OrchestrationStateError(RuntimeError):
    """A guarded orchestration transition was rejected."""


class RecoveryOrchestrationRepository:
    """Persist guarded recovery state transitions."""

    def __init__(
        self,
        *,
        connection: sqlite3.Connection,
        process_lock: RecoveryProcessLock,
        participate_in_transaction: bool = False,
    ):
        if not isinstance(connection, sqlite3.Connection):
            raise OrchestrationStateError(
                "Invalid database connection"
            )

        if type(process_lock) is not RecoveryProcessLock:
            raise OrchestrationStateError(
                "Invalid process lock"
            )

        process_lock.assert_owned()

        self._connection = connection
        self._process_lock = process_lock

        self._journal = RecoveryExecutionJournalRepository(
            connection=connection,
            participate_in_transaction=(
                participate_in_transaction
            ),
        )

    def _check_connection(self):
        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise OrchestrationStateError(
                "Existing database transaction"
            )

        foreign_keys = self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if foreign_keys is None or foreign_keys[0] != 1:
            raise OrchestrationStateError(
                "Foreign keys must be enabled"
            )

        temporary_objects = self._connection.execute(
            """
            SELECT name
            FROM sqlite_temp_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone()

        if temporary_objects is not None:
            raise OrchestrationStateError(
                "Temporary database objects are not allowed"
            )


    def resume_manual_fencing_owned(
        self,
        *,
        fencing_intent,
        fencing_request_json,
        manual_evidence,
        successor_intent,
        successor_request_json,
        recovery_site_ready,
        replication_ready,
        standby_ready,
        safety_observed_at,
        participate_in_transaction=False,
    ):
        """Atomically prepare manual recovery without dispatching it."""

        import os
        from datetime import datetime, timezone

        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalStatus,
            RecoveryExecutionStage,
        )

        from app.models.manual_fencing_journal import (
            ManualFencingJournalEvidence,
        )

        from app.db.recovery_execution_journal_repository import (
            RecoveryExecutionJournalRepository,
        )

        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        from app.services.recovery_execution_journal import (
            restore_journal_request,
            build_journal_operation,
        )

        from app.db.manual_fencing_journal_source_guard import (
            assert_manual_fencing_sources,
        )

        def assert_enabled():
            if (
                os.environ.get(
                    "ELDERBERRY_AUTO_RECOVERY_ENABLED"
                ) != "true"
                or os.environ.get(
                    "ELDERBERRY_AUTO_EXECUTION_ENABLED"
                ) != "true"
            ):
                raise PermissionError(
                    "AUTOMATIC_EXECUTION_DISABLED"
                )

        def assert_readiness():
            if not all(
                value is True
                for value in (
                    recovery_site_ready,
                    replication_ready,
                    standby_ready,
                )
            ):
                raise PermissionError(
                    "RECOVERY_READINESS_UNSATISFIED"
                )

            if (
                not isinstance(
                    safety_observed_at, datetime
                )
                or safety_observed_at.utcoffset() is None
                or not 0 <= (
                    datetime.now(timezone.utc)
                    - safety_observed_at
                ).total_seconds() <= 30
            ):
                raise PermissionError(
                    "RECOVERY_READINESS_STALE"
                )

        self._process_lock.assert_owned()
        if type(participate_in_transaction) is not bool:
            raise TypeError("Invalid transaction ownership")

        if participate_in_transaction:
            self._process_lock.assert_owned()

            if not self._connection.in_transaction:
                raise OrchestrationStateError(
                    "Active outer transaction required"
                )

            if self._connection.execute(
                "PRAGMA foreign_keys"
            ).fetchone()[0] != 1:
                raise OrchestrationStateError(
                    "Foreign keys must be enabled"
                )

            if self._connection.execute(
                "SELECT name FROM sqlite_temp_master "
                "WHERE type IN ('table', 'view', 'trigger') "
                "LIMIT 1"
            ).fetchone() is not None:
                raise OrchestrationStateError(
                    "Temporary database objects are not allowed"
                )
        else:
            self._check_connection()

        assert_enabled()
        assert_readiness()

        if (
            type(fencing_intent) is not JournalEntry
            or type(successor_intent) is not JournalEntry
            or type(manual_evidence)
                is not ManualFencingJournalEvidence
        ):
            raise TypeError(
                "Manual recovery journal inputs required"
            )

        fencing_intent = JournalEntry.model_validate(
            fencing_intent.model_dump()
        )

        successor_intent = JournalEntry.model_validate(
            successor_intent.model_dump()
        )

        manual_evidence = (
            ManualFencingJournalEvidence.model_validate(
                manual_evidence.model_dump()
            )
        )

        first = fencing_intent.operation
        successor = successor_intent.operation

        if (
            fencing_intent.status
                is not JournalStatus.INTENT_RECORDED
            or fencing_intent.revision != 0
            or successor_intent.status
                is not JournalStatus.INTENT_RECORDED
            or successor_intent.revision != 0
            or first.stage
                is not RecoveryExecutionStage.PRIMARY_FENCING
            or successor.stage
                is not RecoveryExecutionStage.CNPG_PROMOTION
            or first != manual_evidence.operation
            or first.event_id != successor.event_id
            or first.incident_id != successor.incident_id
            or first.attempt_id != successor.attempt_id
            or first.lock_acquired_at
                != successor.lock_acquired_at
            or successor.predecessor_operation_ids
                != (first.operation_id,)
        ):
            raise PermissionError(
                "MANUAL_RECOVERY_CHAIN_MISMATCH"
            )

        restore_journal_request(
            operation=first,
            request_json=fencing_request_json,
        )

        successor_template = restore_journal_request(
            operation=successor,
            request_json=successor_request_json,
        )

        journal = RecoveryExecutionJournalRepository(
            connection=self._connection,
            participate_in_transaction=participate_in_transaction,
        )

        evidence_repository = RecoveryStageEvidenceRepository(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        if participate_in_transaction:
            self._connection.execute(
                "SAVEPOINT manual_recovery_reentry"
            )
        else:
            self._connection.execute("BEGIN IMMEDIATE")

        try:
            self._process_lock.assert_owned()

            assert_enabled()
            assert_readiness()

            assert_manual_fencing_sources(
                connection=self._connection,
                process_lock=self._process_lock,
                evidence=manual_evidence,
            )

            lock_time = journal._check_context(
                first,
                require_active_stage=False,
            )

            manual_entry = (
                journal._record_manual_fencing_in_transaction(
                    intent=fencing_intent,
                    request_json=fencing_request_json,
                    evidence=manual_evidence,
                    process_lock=self._process_lock,
                )
            )

            # Generate the actual successor only after the
            # manual predecessor has been durably recorded.
            successor_requested_at = datetime.now(
                timezone.utc
            )

            if (
                successor_requested_at
                    < manual_entry.recorded_at
            ):
                raise PermissionError(
                    "SUCCESSOR_CLOCK_REGRESSION"
                )

            successor_payload = (
                successor_template.model_dump()
            )

            successor_payload["requested_at"] = (
                successor_requested_at
            )

            successor_request = (
                type(successor_template).model_validate(
                    successor_payload
                )
            )

            successor = build_journal_operation(
                request=successor_request,
                attempt_id=first.attempt_id,
                lock_acquired_at=first.lock_acquired_at,
            )

            successor_request_json = (
                successor_request.model_dump_json()
            )

            successor_intent = JournalEntry(
                operation=successor,
                status=JournalStatus.INTENT_RECORDED,
                revision=0,
                recorded_at=datetime.now(timezone.utc),
                reason="CNPG promotion intent after manual fencing",
            )

            restore_journal_request(
                operation=successor,
                request_json=successor_request_json,
            )

            if (
                successor.predecessor_operation_ids
                    != (first.operation_id,)
                or successor.requested_at
                    < manual_entry.recorded_at
            ):
                raise PermissionError(
                    "SUCCESSOR_CHRONOLOGY_INVALID"
                )

            assert_manual_fencing_sources(
                connection=self._connection,
                process_lock=self._process_lock,
                evidence=manual_evidence,
            )

            recovery_reason = (
                "Administrator-attested fencing; "
                "CNPG promotion intent prepared"
            )

            updated = self._connection.execute("""
                UPDATE main.recovery_events
                SET status = 'RECOVERING',
                    reason = ?
                WHERE event_id = ?
                  AND incident_id = ?
                  AND incident_status = 'OPEN'
                  AND failure_type = 'SITE_OUTAGE'
                  AND status = 'HOLD'
                  AND EXISTS (
                    SELECT 1
                    FROM main.recovery_execution_locks l
                    WHERE l.event_id = recovery_events.event_id
                      AND l.lock_name = 'GLOBAL_RECOVERY'
                      AND l.acquired_at = ?
                  )
            """, (
                recovery_reason,
                first.event_id,
                first.incident_id,
                lock_time,
            ))

            if updated.rowcount != 1:
                raise PermissionError(
                    "MANUAL_RECOVERY_STATE_CONFLICT"
                )

            self._connection.execute(
                """
                INSERT INTO main.recovery_audit_logs
                    (event_id, from_status, to_status,
                     reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    first.event_id,
                    RecoveryStatus.HOLD.value,
                    RecoveryStatus.RECOVERING.value,
                    recovery_reason,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

            insert_recovery_alert(
                self._connection,
                first.event_id,
                RecoveryStatus.RECOVERING,
                recovery_reason,
            )

            persisted_successor = (
                journal._record_intent_in_transaction(
                    successor_intent,
                    request_json=successor_request_json,
                )
            )

            if persisted_successor != successor_intent:
                raise RuntimeError(
                    "CNPG_INTENT_READBACK_MISMATCH"
                )

            chain = (
                evidence_repository
                ._assert_durable_chain_in_transaction(
                    predecessors=(manual_entry,),
                )
            )

            if chain != (manual_evidence,):
                raise RuntimeError(
                    "MANUAL_DURABLE_CHAIN_MISMATCH"
                )

            if journal._load_history(
                successor.operation_id
            ) != (successor_intent,):
                raise RuntimeError(
                    "CNPG_JOURNAL_READBACK_MISMATCH"
                )

            state_rows = self._connection.execute("""
                SELECT status, reason, incident_status
                FROM main.recovery_events
                WHERE event_id = ?
                  AND incident_id = ?
            """, (
                first.event_id,
                first.incident_id,
            )).fetchall()

            if (
                len(state_rows) != 1
                or tuple(state_rows[0]) != (
                    "RECOVERING",
                    recovery_reason,
                    "OPEN",
                )
            ):
                raise RuntimeError(
                    "MANUAL_RECOVERY_STATE_READBACK_MISMATCH"
                )

            journal._check_context(
                successor,
                require_active_stage=True,
            )

            assert_enabled()
            assert_readiness()

            self._process_lock.assert_owned()

            if not self._connection.in_transaction:
                raise RuntimeError(
                    "MANUAL_RECOVERY_TRANSACTION_LOST"
                )

            if participate_in_transaction:
                self._connection.execute(
                    "RELEASE SAVEPOINT manual_recovery_reentry"
                )
            else:
                self._connection.commit()

            return manual_entry, persisted_successor

        except BaseException:
            if participate_in_transaction:
                self._connection.execute(
                    "ROLLBACK TO SAVEPOINT manual_recovery_reentry"
                )
                self._connection.execute(
                    "RELEASE SAVEPOINT manual_recovery_reentry"
                )
            else:
                self._connection.rollback()
            raise

    def transition_owned(
        self,
        *,
        event_id: str,
        incident_id: str,
        attempt_id: str,
        lock_acquired_at: datetime,
        expected_status: RecoveryStatus,
        new_status: RecoveryStatus,
        reason: str,
        successor_entry=None,
        successor_request_json=None,
        expected_external_provider=None,
        expected_external_verifier=None,
    ) -> RecoveryState:

        """Transition a locked recovery event atomically."""

        if (
            (expected_status, new_status) in (
                (
                    RecoveryStatus.VALIDATING,
                    RecoveryStatus.RECOVERING,
                ),
                (
                    RecoveryStatus.RECOVERING,
                    RecoveryStatus.VERIFYING,
                ),
            )
            and successor_entry is None
            and successor_request_json is None
        ):
            raise ValueError(
                "Atomic successor intent required"
            )

        if (successor_entry is None) != (
            successor_request_json is None
        ):
            raise ValueError(
                "Incomplete successor intent"
            )

        if successor_entry is not None:
            if type(successor_entry) is not JournalEntry:
                raise TypeError('Invalid successor journal entry')

            if (
                type(expected_status) is not RecoveryStatus
                or type(new_status) is not RecoveryStatus
            ):
                raise TypeError('Invalid successor transition status')

            from app.services.recovery_execution_journal import (
                restore_journal_request,
            )

            if type(successor_request_json) is not str:
                raise TypeError(
                    "Invalid successor request"
                )

            if (
                expected_status.value,
                new_status.value,
            ) not in {
                ("VALIDATING", "RECOVERING"),
                ("RECOVERING", "VERIFYING"),
            }:
                raise ValueError(
                    "Successor transition not permitted"
                )

            if (
                successor_entry.status.value
                != "INTENT_RECORDED"
                or successor_entry.revision != 0
            ):
                raise ValueError(
                    "Invalid successor journal state"
                )

            operation = successor_entry.operation

            if (
                operation.event_id != event_id
                or operation.incident_id != incident_id
                or operation.attempt_id != attempt_id
                or operation.lock_acquired_at
                != lock_acquired_at
            ):
                raise ValueError(
                    "Successor context mismatch"
                )

            restore_journal_request(
                operation=operation,
                request_json=successor_request_json,
            )


        for value in (
            event_id,
            incident_id,
            attempt_id,
        ):
            if (
                type(value) is not str
                or not value
                or len(value) > 128
                or value.strip() != value
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise OrchestrationStateError(
                    "Invalid recovery identity"
                )

        if (
            not isinstance(lock_acquired_at, datetime)
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset() is None
            or lock_acquired_at > datetime.now(timezone.utc)
        ):
            raise OrchestrationStateError(
                "Invalid lock timestamp"
            )

        if (
            type(reason) is not str
            or not reason
            or len(reason) > 1024
            or reason.strip() != reason
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in reason
            )
        ):
            raise OrchestrationStateError(
                "Invalid transition reason"
            )

        if (
            type(expected_status) is not RecoveryStatus
            or type(new_status) is not RecoveryStatus
        ):
            raise OrchestrationStateError(
                "Invalid recovery status"
            )

        required_stages = {
            (
                RecoveryStatus.VALIDATING,
                RecoveryStatus.RECOVERING,
            ): 1,
            (
                RecoveryStatus.RECOVERING,
                RecoveryStatus.VERIFYING,
            ): 4,
            (
                RecoveryStatus.VERIFYING,
                RecoveryStatus.COMPLETED,
            ): 5,
        }

        pair = (expected_status, new_status)

        hold_transition = (
            new_status is RecoveryStatus.HOLD
            and expected_status in (
                RecoveryStatus.VALIDATING,
                RecoveryStatus.RECOVERING,
                RecoveryStatus.VERIFYING,
            )
        )

        if pair not in required_stages and not hold_transition:
            raise OrchestrationStateError(
                "Unsupported orchestration transition"
            )

        self._check_connection()

        history = self._journal.list_locked_operations()

        if any(
            entry.operation.event_id != event_id
            or entry.operation.incident_id != incident_id
            or entry.operation.attempt_id != attempt_id
            or entry.operation.lock_acquired_at != lock_acquired_at
            for entry in history
        ):
            raise OrchestrationStateError(
                "Journal recovery context mismatch"
            )

        if not hold_transition:
            count = required_stages[pair]

            if len(history) != count:
                raise OrchestrationStateError(
                    "Required stage history is incomplete"
                )

            if tuple(
                entry.operation.stage
                for entry in history
            ) != STAGE_ORDER[:count]:
                raise OrchestrationStateError(
                    "Recovery stage sequence mismatch"
                )

            from app.services.recovery_predecessor_status import (
                is_manual_fencing_entry,
                load_completed_predecessor,
            )

            for position, entry in enumerate(history):
                if entry.status is JournalStatus.VERIFIED:
                    continue

                if (
                    position != 0
                    or count <= 1
                    or not is_manual_fencing_entry(entry)
                ):
                    raise OrchestrationStateError(
                        "Independent verification is incomplete"
                    )

                load_completed_predecessor(
                    connection=self._connection,
                    process_lock=self._process_lock,
                    entry=entry,
                )

                self._process_lock.assert_owned()

        if successor_entry is not None:

            operation = successor_entry.operation

            if (
                len(history) >= len(STAGE_ORDER)
                or operation.stage is not STAGE_ORDER[len(history)]
                or operation.predecessor_operation_ids != tuple(
                    entry.operation.operation_id
                    for entry in history
                )
                or operation.operation_id in {
                    entry.operation.operation_id
                    for entry in history
                }
                or any(
                    entry.revision != 3
                    and not (
                        position == 0
                        and len(history) > 1
                        and entry.status
                            is JournalStatus.MANUAL_ATTESTED
                        and entry.revision == 1
                    )
                    for position, entry in enumerate(history)
                )
            ):
                raise OrchestrationStateError(
                    "Successor stage or predecessor mismatch"
                )

        expected_revisions = {
            entry.operation.operation_id: entry.revision
            for entry in history
        }

        connection = self._connection

        probe_repository = None

        if new_status is RecoveryStatus.COMPLETED:
            from app.db.external_service_probe_journal_repository import (
                ExternalServiceProbeJournalRepository,
            )

            candidate = history[4]

            identities = (
                expected_external_provider,
                expected_external_verifier,
            )

            if (
                any(
                    type(value) is not str
                    or not value
                    or len(value) > 128
                    or value.strip() != value
                    or value.startswith("internal:")
                    or any(
                        ord(char) < 32 or ord(char) == 127
                        for char in value
                    )
                    for value in identities
                )
                or expected_external_provider
                    == expected_external_verifier
                or candidate.executor
                    != expected_external_provider
                or candidate.verifier
                    != expected_external_verifier
            ):
                raise OrchestrationStateError(
                    "Trusted external finalization identity required"
                )


            probe_repository = ExternalServiceProbeJournalRepository(
                connection=connection,
                process_lock=self._process_lock,
                attempt_id=attempt_id,
                lock_acquired_at=lock_acquired_at,
                expected_provider=expected_external_provider,
            )

            self._process_lock.assert_owned()

            if connection.in_transaction:
                raise OrchestrationStateError(
                    "Finalization connection must be idle"
                )

        connection.execute("BEGIN IMMEDIATE")

        try:
            self._process_lock.assert_owned()

            row = connection.execute(
                """
                SELECT e.event_id,
                       e.incident_id,
                       e.incident_status,
                       e.failure_type,
                       e.status,
                       e.reason,
                       l.acquired_at
                FROM main.recovery_events AS e
                JOIN main.recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = ?
                """,
                (event_id, "GLOBAL_RECOVERY"),
            ).fetchone()

            if row is None:
                raise OrchestrationStateError(
                    "Global recovery lock is unavailable"
                )

            raw_lock_time = row[6]

            if (
                row[0] != event_id
                or row[1] != incident_id
                or row[2] != "OPEN"
                or row[3] != "SITE_OUTAGE"
                or row[4] != expected_status.value
                or datetime.fromisoformat(
                    raw_lock_time
                ) != lock_acquired_at
            ):
                raise OrchestrationStateError(
                    "Recovery state or lock context changed"
                )

            revisions = connection.execute(
                """
                SELECT o.operation_id,
                       MAX(j.revision)
                FROM main.recovery_execution_operations AS o
                LEFT JOIN main.recovery_execution_journal AS j
                  ON j.operation_id = o.operation_id
                WHERE o.event_id = ?
                  AND o.lock_acquired_at = ?
                GROUP BY o.operation_id
                LIMIT 6
                """,
                (event_id, raw_lock_time),
            ).fetchall()

            if {
                item[0]: item[1]
                for item in revisions
            } != expected_revisions:
                raise OrchestrationStateError(
                    "Journal history changed concurrently"
                )

            if new_status is RecoveryStatus.COMPLETED:
                from app.db.recovery_stage_evidence_repository import (
                    RecoveryStageEvidenceRepository,
                )

                evidence_repository = RecoveryStageEvidenceRepository(
                    connection=connection,
                    process_lock=self._process_lock,
                )

                evidence_repository._assert_durable_chain_in_transaction(
                    predecessors=tuple(history[:4]),
                )

                candidate = history[4]

                if candidate.operation.predecessor_operation_ids != tuple(
                    entry.operation.operation_id
                    for entry in history[:4]
                ):
                    raise OrchestrationStateError(
                        "External predecessor chain mismatch"
                    )

                probe_repository._assert_finalization_evidence_in_transaction(
                    candidate=candidate,
                )

                self._process_lock.assert_owned()

            current = RecoveryState(
                event_id=event_id,
                status=expected_status,
                reason=row[5],
            )

            updated = transition(
                current,
                new_status,
                reason,
            )

            cursor = connection.execute(
                """
                UPDATE main.recovery_events
                SET status = ?, reason = ?
                WHERE event_id = ?
                  AND incident_id = ?
                  AND incident_status = 'OPEN'
                  AND failure_type = 'SITE_OUTAGE'
                  AND status = ?
                  AND EXISTS (
                      SELECT 1
                      FROM main.recovery_execution_locks
                      WHERE lock_name = 'GLOBAL_RECOVERY'
                        AND event_id = ?
                        AND acquired_at = ?
                  )
                """,
                (
                    updated.status.value,
                    updated.reason,
                    event_id,
                    incident_id,
                    expected_status.value,
                    event_id,
                    raw_lock_time,
                ),
            )

            if cursor.rowcount != 1:
                raise OrchestrationStateError(
                    "Concurrent recovery state change"
                )

            connection.execute(
                """
                INSERT INTO main.recovery_audit_logs
                    (event_id, from_status, to_status,
                     reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    expected_status.value,
                    updated.status.value,
                    updated.reason,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

            insert_recovery_alert(
                connection,
                event_id,
                updated.status,
                updated.reason,
            )

            if new_status is RecoveryStatus.COMPLETED:
                lock_cursor = connection.execute(
                    """
                    DELETE FROM main.recovery_execution_locks
                    WHERE lock_name = 'GLOBAL_RECOVERY'
                      AND event_id = ?
                      AND acquired_at = ?
                    """,
                    (event_id, raw_lock_time),
                )

                if lock_cursor.rowcount != 1:
                    raise OrchestrationStateError(
                        "Verified recovery lock release failed"
                    )

            self._process_lock.assert_owned()

            if successor_entry is not None:
                from app.db.recovery_execution_journal_repository import (
                    RecoveryExecutionJournalRepository,
                )
                repository = self._journal
                if type(repository) is not RecoveryExecutionJournalRepository:
                    raise TypeError('Invalid journal repository')
                recorded = repository._record_intent_in_transaction(
                    successor_entry,
                    request_json=successor_request_json,
                )
                if recorded != successor_entry:
                    raise RuntimeError('Successor readback mismatch')
            self._process_lock.assert_owned()

            if successor_entry is not None:
                from app.db.recovery_stage_evidence_repository import (
                    RecoveryStageEvidenceRepository,
                )

                evidence_repository = RecoveryStageEvidenceRepository(
                    connection=self._connection,
                    process_lock=self._process_lock,
                )

                evidence_repository._assert_durable_chain_in_transaction(
                    predecessors=tuple(history),
                )

                self._process_lock.assert_owned()
            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        return updated
