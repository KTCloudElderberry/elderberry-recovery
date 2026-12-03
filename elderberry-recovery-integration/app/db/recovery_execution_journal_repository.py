"""Recovery execution journal persistence.

The repository accepts an explicit SQLite connection.
It never opens a database or installs a schema.

Journal metadata does not authorize infrastructure
execution, retry, rollback, finalization or lock release.
"""

from contextlib import contextmanager
from datetime import datetime, timezone
import sqlite3

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalOperation,
    JournalStatus,
    RecoveryExecutionStage,
    STAGE_ORDER,
    SUCCESS_OUTCOMES,
    validate_journal_transition,
)


class JournalRepositoryError(RuntimeError):
    """Journal persistence or integrity failure."""


class JournalConflictError(JournalRepositoryError):
    """Conflicting operation, revision or recovery context."""


class JournalIntegrityError(JournalRepositoryError):
    """Stored journal metadata failed validation."""


MAX_HISTORY_ENTRIES = 16


def _timestamp(value: datetime) -> str:
    if not isinstance(value, datetime):
        raise JournalIntegrityError(
            "Invalid journal timestamp"
        )

    if value.tzinfo is None or value.utcoffset() is None:
        raise JournalIntegrityError(
            "Timezone-aware timestamp required"
        )

    return value.astimezone(
        timezone.utc
    ).isoformat()


def _parse_timestamp(value: str) -> datetime:
    if not isinstance(value, str):
        raise JournalIntegrityError(
            "Invalid stored timestamp"
        )

    try:
        parsed = datetime.fromisoformat(value)
        _timestamp(parsed)
        return parsed
    except (ValueError, TypeError) as exc:
        raise JournalIntegrityError(
            "Invalid stored timestamp"
        ) from exc


def _check_identifier(value: str) -> None:
    if (
        type(value) is not str
        or not 1 <= len(value) <= 128
        or value != value.strip()
        or any(
            ord(char) < 32 or ord(char) == 127
            for char in value
        )
    ):
        raise ValueError(
            "Invalid journal identifier"
        )


def _validate_entry(entry: JournalEntry) -> JournalEntry:
    if not isinstance(entry, JournalEntry):
        raise TypeError(
            "JournalEntry is required"
        )

    entry = JournalEntry.model_validate(
        entry.model_dump()
    )

    if entry.recorded_at > datetime.now(timezone.utc):
        raise JournalConflictError(
            "Future journal record is not allowed"
        )

    if entry.outcome is SUCCESS_OUTCOMES[
        entry.operation.stage
    ]:
        if not entry.execution_evidence_reference:
            raise JournalConflictError(
                "Successful execution evidence is required"
            )

        if entry.executor.startswith("internal:"):
            raise JournalConflictError(
                "Internal fallback cannot establish success"
            )

    return entry


class RecoveryExecutionJournalRepository:
    """Append-only journal with explicit transactions."""

    def __init__(
        self,
        *,
        connection: sqlite3.Connection,
        participate_in_transaction: bool = False,
    ):
        if not isinstance(
            connection,
            sqlite3.Connection,
        ):
            raise TypeError(
                "SQLite connection is required"
            )

        self._connection = connection
        self._check_connection(
            participate_in_transaction=(
                participate_in_transaction
            )
        )

    @classmethod
    def read_completed_history(
        cls, *, connection, operation_id
    ):
        """Validate historical journal records without mutation authority."""
        if not isinstance(connection, sqlite3.Connection):
            raise TypeError("SQLite connection required")

        if not connection.in_transaction:
            raise JournalIntegrityError(
                "Historical review transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise JournalIntegrityError(
                "Foreign keys required"
            )

        if connection.execute("""
            SELECT name FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
        """).fetchone() is not None:
            raise JournalIntegrityError(
                "Temporary schema objects forbidden"
            )

        reader = object.__new__(cls)
        reader._connection = connection

        history = reader._load_history(operation_id)

        if (
            len(history) != 4
            or tuple(entry.revision for entry in history)
                != (0, 1, 2, 3)
            or tuple(entry.status for entry in history) != (
                JournalStatus.INTENT_RECORDED,
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
                JournalStatus.VERIFIED,
            )
        ):
            raise JournalIntegrityError(
                "Complete verified history required"
            )

        operation = history[-1].operation

        event = connection.execute("""
            SELECT incident_id, status
            FROM main.recovery_events
            WHERE event_id = ?
        """, (operation.event_id,)).fetchone()

        if (
            event is None
            or event[0] != operation.incident_id
            or event[1] != "COMPLETED"
        ):
            raise JournalIntegrityError(
                "Completed recovery required"
            )

        if connection.execute("""
            SELECT 1
            FROM main.recovery_execution_locks
            WHERE event_id = ?
            LIMIT 1
        """, (operation.event_id,)).fetchone():
            raise JournalIntegrityError(
                "Active recovery lock exists"
            )

        return history

    def _check_connection(
        self,
        *,
        participate_in_transaction=False,
    ) -> None:
        connection = self._connection

        if type(participate_in_transaction) is not bool:
            raise TypeError("Invalid transaction ownership")

        if participate_in_transaction:
            if not connection.in_transaction:
                raise JournalConflictError(
                    "Active outer transaction required"
                )

            if connection.execute(
                "PRAGMA foreign_keys"
            ).fetchone()[0] != 1:
                raise JournalConflictError(
                    "Foreign keys required"
                )

            if connection.execute(
                "SELECT name FROM sqlite_temp_master"
            ).fetchone() is not None:
                raise JournalConflictError(
                    "Temporary schema objects forbidden"
                )

            if any(
                row[1] not in ("main", "temp")
                for row in connection.execute(
                    "PRAGMA database_list"
                )
            ):
                raise JournalConflictError(
                    "Attached databases forbidden"
                )

        elif connection.in_transaction:
            raise JournalConflictError(
                "An idle dedicated connection is required"
            )

        row = connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if row is None or row[0] != 1:
            raise JournalIntegrityError(
                "Foreign key enforcement is required"
            )

        temporary_objects = connection.execute(
            """
            SELECT name
            FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone()

        if temporary_objects is not None:
            raise JournalIntegrityError(
                "Temporary schema objects are not allowed"
            )

    @contextmanager
    def _transaction(self, *, write: bool):
        self._check_connection()

        connection = self._connection

        connection.execute(
            "BEGIN IMMEDIATE" if write else "BEGIN"
        )

        try:
            yield
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

    def _check_context(
        self,
        operation: JournalOperation,
        *,
        require_active_stage: bool,
    ) -> str:
        rows = self._connection.execute(
            """
            SELECT
                e.incident_id,
                e.incident_status,
                e.failure_type,
                e.status,
                l.acquired_at
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
            LIMIT 2
            """,
            (operation.event_id,),
        ).fetchall()

        if len(rows) != 1:
            raise JournalConflictError(
                "Recovery lock is absent or ambiguous"
            )

        row = rows[0]

        if (
            row[0] != operation.incident_id
            or row[1] != "OPEN"
            or row[2] != "SITE_OUTAGE"
        ):
            raise JournalConflictError(
                "Recovery incident context mismatch"
            )

        acquired_at = _parse_timestamp(row[4])

        if acquired_at != operation.lock_acquired_at:
            raise JournalConflictError(
                "Recovery lock generation mismatch"
            )

        if require_active_stage:
            allowed = {
                RecoveryExecutionStage.PRIMARY_FENCING:
                    {"VALIDATING", "RECOVERING"},
                RecoveryExecutionStage.CNPG_PROMOTION:
                    {"RECOVERING"},
                RecoveryExecutionStage.POSTGRES_WRITE:
                    {"RECOVERING"},
                RecoveryExecutionStage.CLOUDFLARE_DNS:
                    {"RECOVERING"},
                RecoveryExecutionStage.EXTERNAL_SERVICE:
                    {"VERIFYING"},
            }

            if row[3] not in allowed[operation.stage]:
                raise JournalConflictError(
                    "Recovery state does not match stage"
                )

        elif row[3] not in {
            "VALIDATING",
            "RECOVERING",
            "VERIFYING",
            "HOLD",
            "FAILED",
        }:
            raise JournalConflictError(
                "Recovery state does not permit journal recording"
            )

        return row[4]

    def _load_operation(
        self,
        operation_id: str,
    ):
        row = self._connection.execute(
            """
            SELECT
                operation_id,
                event_id,
                incident_id,
                attempt_id,
                stage,
                request_sha256,
                lock_acquired_at,
                requested_at,
                operation_json
            FROM main.recovery_execution_operations
            WHERE operation_id = ?
            """,
            (operation_id,),
        ).fetchone()

        if row is None:
            return None

        try:
            operation = JournalOperation.model_validate_json(
                row[8]
            )

            if (
                operation.operation_id != row[0]
                or operation.event_id != row[1]
                or operation.incident_id != row[2]
                or operation.attempt_id != row[3]
                or operation.stage.value != row[4]
                or operation.request_sha256 != row[5]
                or operation.lock_acquired_at
                    != _parse_timestamp(row[6])
                or operation.requested_at
                    != _parse_timestamp(row[7])
            ):
                raise JournalIntegrityError(
                    "Operation columns and JSON differ"
                )

            return operation, row[6]

        except JournalIntegrityError:
            raise
        except Exception as exc:
            raise JournalIntegrityError(
                "Stored operation metadata is invalid"
            ) from exc

    def _load_history(
        self,
        operation_id: str,
    ) -> tuple[JournalEntry, ...]:
        loaded = self._load_operation(operation_id)

        rows = self._connection.execute(
            """
            SELECT
                operation_id,
                revision,
                status,
                recorded_at,
                entry_json
            FROM main.recovery_execution_journal
            WHERE operation_id = ?
            ORDER BY revision ASC
            LIMIT ?
            """,
            (
                operation_id,
                MAX_HISTORY_ENTRIES + 1,
            ),
        ).fetchall()

        if loaded is None:
            if rows:
                raise JournalIntegrityError(
                    "Journal has no operation"
                )
            return ()

        if not rows:
            raise JournalIntegrityError(
                "Operation has no intent record"
            )

        if len(rows) > MAX_HISTORY_ENTRIES:
            raise JournalIntegrityError(
                "Journal history exceeds allowed size"
            )

        operation, _ = loaded
        entries = []

        try:
            for index, row in enumerate(rows):
                entry = JournalEntry.model_validate_json(
                    row[4]
                )

                entry = _validate_entry(entry)

                if (
                    row[0] != operation_id
                    or row[1] != index
                    or entry.revision != index
                    or entry.status.value != row[2]
                    or entry.recorded_at
                        != _parse_timestamp(row[3])
                    or entry.operation != operation
                ):
                    raise JournalIntegrityError(
                        "Journal columns and JSON differ"
                    )

                if index == 0:
                    if entry.status is not (
                        JournalStatus.INTENT_RECORDED
                    ):
                        raise JournalIntegrityError(
                            "Initial intent record is absent"
                        )
                else:
                    entry = validate_journal_transition(
                        entries[-1],
                        entry,
                    )

                entries.append(entry)

            return tuple(entries)

        except JournalIntegrityError:
            raise
        except Exception as exc:
            raise JournalIntegrityError(
                "Stored journal history is invalid"
            ) from exc

    def _check_predecessors(
        self,
        operation: JournalOperation,
        *,
        lock_acquired_at: str,
    ) -> None:
        expected_stages = STAGE_ORDER[
            :STAGE_ORDER.index(operation.stage)
        ]

        predecessors = operation.predecessor_operation_ids

        if len(predecessors) != len(expected_stages):
            raise JournalConflictError(
                "Invalid predecessor count"
            )

        for index, (
            predecessor_id,
            expected_stage,
        ) in enumerate(
            zip(predecessors, expected_stages)
        ):
            loaded = self._load_operation(
                predecessor_id
            )

            if loaded is None:
                raise JournalConflictError(
                    "Predecessor operation is absent"
                )

            previous_operation, previous_lock = loaded

            if (
                previous_operation.event_id
                    != operation.event_id
                or previous_operation.incident_id
                    != operation.incident_id
                or previous_operation.attempt_id
                    != operation.attempt_id
                or previous_operation.stage
                    is not expected_stage
                or previous_lock != lock_acquired_at
                or previous_operation.lock_acquired_at
                    != operation.lock_acquired_at
                or previous_operation.predecessor_operation_ids
                    != predecessors[:index]
            ):
                raise JournalConflictError(
                    "Predecessor identity mismatch"
                )

            history = self._load_history(
                predecessor_id
            )

            if (
                not history
                or history[-1].recorded_at
                    > operation.requested_at
            ):
                raise JournalConflictError(
                    "Predecessor history is invalid"
                )

            previous = history[-1]

            if previous.status is JournalStatus.MANUAL_ATTESTED:
                if (
                    index != 0
                    or expected_stage
                        is not RecoveryExecutionStage.PRIMARY_FENCING
                    or previous.revision != 1
                ):
                    raise JournalConflictError(
                        "Invalid manual fencing predecessor"
                    )

                from app.services.recovery_predecessor_status import (
                    validate_completed_predecessor,
                )

                from app.models.manual_fencing_journal import (
                    ManualFencingJournalEvidence,
                )

                import hashlib

                try:
                    row = self._connection.execute("""
                        SELECT payload_json, payload_sha256
                        FROM main.manual_fencing_execution_journal
                        WHERE operation_id = ?
                    """, (predecessor_id,)).fetchone()

                    if row is None:
                        raise ValueError(
                            "Manual fencing evidence missing"
                        )

                    payload, digest = row

                    if hashlib.sha256(
                        payload.encode("utf-8")
                    ).hexdigest() != digest:
                        raise ValueError(
                            "Manual fencing checksum mismatch"
                        )

                    evidence = (
                        ManualFencingJournalEvidence
                        .model_validate_json(payload)
                    )

                    validate_completed_predecessor(
                        entry=previous,
                        manual_evidence=evidence,
                    )

                except Exception as exc:
                    raise JournalConflictError(
                        "Durable manual fencing predecessor required"
                    ) from exc

            elif (
                previous.status is not JournalStatus.VERIFIED
                or previous.revision != 3
            ):
                raise JournalConflictError(
                    "Predecessor is not verified"
                )

    def _insert_entry(
        self,
        entry: JournalEntry,
    ) -> None:
        self._connection.execute(
            """
            INSERT INTO main.recovery_execution_journal (
                operation_id,
                revision,
                status,
                recorded_at,
                entry_json
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                entry.operation.operation_id,
                entry.revision,
                entry.status.value,
                _timestamp(entry.recorded_at),
                entry.model_dump_json(),
            ),
        )


    def load_durable_request(self, *, operation_id):
        """Read operation and request from one database snapshot."""
        from app.db.recovery_request_store import (
            load_request_json,
            RecoveryRequestStoreError,
        )

        with self._transaction(write=False):
            stored = self._load_operation(operation_id)

            if stored is None:
                raise RecoveryRequestStoreError(
                    "Journal operation unavailable"
                )

            operation, _ = stored

            request_json = load_request_json(
                self._connection,
                operation_id=operation_id,
            )

            return operation, request_json


    def _record_intent_in_transaction(
        self,
        entry: JournalEntry,
        *,
        request_json: str | None = None,
        manual_evidence=None,
        process_lock=None,
    ) -> JournalEntry:
        """Persist intent inside an existing write transaction."""

        if not self._connection.in_transaction:
            raise JournalConflictError(
                "Active intent transaction required"
            )

        foreign_keys = self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if (
            foreign_keys is None
            or foreign_keys[0] != 1
        ):
            raise JournalConflictError(
                "Foreign keys required"
            )

        entry = _validate_entry(entry)

        if (
            entry.status is not JournalStatus.INTENT_RECORDED
            or entry.revision != 0
        ):
            raise JournalConflictError(
                "Initial intent record is required"
            )

        operation = entry.operation

        if manual_evidence is not None:
            from app.models.manual_fencing_journal import (
                ManualFencingJournalEvidence,
            )

            from app.db.manual_fencing_journal_source_guard import (
                assert_manual_fencing_sources,
            )

            from app.services.recovery_execution_journal import (
                restore_journal_request,
            )

            if (
                type(manual_evidence)
                    is not ManualFencingJournalEvidence
                or process_lock is None
                or request_json is None
                or operation.stage
                    is not RecoveryExecutionStage.PRIMARY_FENCING
                or manual_evidence.operation != operation
            ):
                raise JournalConflictError(
                    "Invalid manual fencing intent context"
                )

            process_lock.assert_owned()

            restored_request = restore_journal_request(
                operation=operation,
                request_json=request_json,
            )

            target_rows = self._connection.execute("""
                SELECT fencing_target_id
                FROM main.recovery_postgres_lineage_baselines
                WHERE baseline_id = ?
            """, (
                manual_evidence.baseline_id,
            )).fetchall()

            if (
                len(target_rows) != 1
                or restored_request.target_id
                    != target_rows[0][0]
            ):
                raise JournalConflictError(
                    "Manual fencing request target mismatch"
                )

            assert_manual_fencing_sources(
                connection=self._connection,
                process_lock=process_lock,
                evidence=manual_evidence,
            )

            rows = self._connection.execute("""
                SELECT status
                FROM main.recovery_events
                WHERE event_id = ?
                  AND incident_id = ?
            """, (
                operation.event_id,
                operation.incident_id,
            )).fetchall()

            if (
                len(rows) != 1
                or rows[0][0] != "HOLD"
            ):
                raise JournalConflictError(
                    "Manual fencing entry requires HOLD"
                )

            lock_acquired_at = self._check_context(
                operation,
                require_active_stage=False,
            )

            existing = self._connection.execute("""
                SELECT operation_id
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                  AND lock_acquired_at = ?
                LIMIT 1
            """, (
                operation.event_id,
                lock_acquired_at,
            )).fetchone()

            if existing is not None:
                raise JournalConflictError(
                    "Existing execution requires reconciliation"
                )

        else:
            if process_lock is not None:
                raise JournalConflictError(
                    "Unexpected manual process lock"
                )

            lock_acquired_at = self._check_context(
                operation,
                require_active_stage=True,
            )

        self._check_predecessors(
            operation,
            lock_acquired_at=lock_acquired_at,
        )

        if self._load_operation(
            operation.operation_id
        ) is not None:
            raise JournalConflictError(
                "Operation already exists"
            )

        self._connection.execute(
            """
            INSERT INTO main.recovery_execution_operations (
                operation_id,
                event_id,
                incident_id,
                attempt_id,
                stage,
                request_sha256,
                lock_acquired_at,
                requested_at,
                operation_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                operation.operation_id,
                operation.event_id,
                operation.incident_id,
                operation.attempt_id,
                operation.stage.value,
                operation.request_sha256,
                lock_acquired_at,
                _timestamp(operation.requested_at),
                operation.model_dump_json(),
            ),
        )

        if request_json is not None:
            from app.db.recovery_request_store import (
                insert_request,
            )

            insert_request(
                self._connection,
                operation_id=operation.operation_id,
                request_json=request_json,
            )

        self._insert_entry(entry)

        history = self._load_history(
            operation.operation_id
        )

        if history != (entry,):
            raise JournalIntegrityError(
                "Intent readback mismatch"
            )

        return entry

    def record_intent(
        self,
        entry: JournalEntry,
        *,
        request_json: str | None = None,
    ) -> JournalEntry:
        entry = _validate_entry(entry)

        if (
            entry.status is not JournalStatus.INTENT_RECORDED
            or entry.revision != 0
        ):
            raise JournalConflictError(
                "Initial intent record is required"
            )

        operation = entry.operation

        try:
            with self._transaction(write=True):
                self._record_intent_in_transaction(
                    entry,
                    request_json=request_json,
                )

            return entry

        except sqlite3.IntegrityError as exc:
            raise JournalConflictError(
                "Intent persistence conflict"
            ) from exc


    def _record_manual_fencing_in_transaction(
        self,
        *,
        intent,
        request_json,
        evidence,
        process_lock,
    ):
        from datetime import datetime, timezone

        from app.db.manual_fencing_journal_repository import (
            ManualFencingJournalRepository,
        )

        from app.services.recovery_predecessor_status import (
            validate_completed_predecessor,
        )

        from app.db.manual_fencing_journal_source_guard import (
            assert_manual_fencing_sources,
        )

        if not self._connection.in_transaction:
            raise JournalConflictError(
                "Active manual fencing transaction required"
            )

        process_lock.assert_owned()

        self._connection.execute(
            "SAVEPOINT manual_fencing_record"
        )

        try:
            recorded = self._record_intent_in_transaction(
                intent,
                request_json=request_json,
                manual_evidence=evidence,
                process_lock=process_lock,
            )

            if recorded != intent:
                raise JournalIntegrityError(
                    "Manual intent readback mismatch"
                )

            repository = ManualFencingJournalRepository(
                connection=self._connection,
                process_lock=process_lock,
            )

            repository.install_schema()

            persisted = repository._record_in_transaction(
                evidence=evidence,
            )

            if persisted != evidence:
                raise JournalIntegrityError(
                    "Manual evidence readback mismatch"
                )

            entry = JournalEntry(
                operation=intent.operation,
                status=JournalStatus.MANUAL_ATTESTED,
                revision=1,
                recorded_at=datetime.now(timezone.utc),
                reason="Administrator-attested persistent fencing",
            )

            entry = validate_journal_transition(
                intent,
                entry,
            )

            validate_completed_predecessor(
                entry=entry,
                manual_evidence=persisted,
            )

            self._insert_entry(entry)

            if self._load_history(
                intent.operation.operation_id
            ) != (intent, entry):
                raise JournalIntegrityError(
                    "Manual journal history mismatch"
                )

            assert_manual_fencing_sources(
                connection=self._connection,
                process_lock=process_lock,
                evidence=persisted,
            )

            process_lock.assert_owned()

            if not self._connection.in_transaction:
                raise JournalIntegrityError(
                    "Manual fencing transaction lost"
                )

            self._connection.execute(
                "RELEASE SAVEPOINT manual_fencing_record"
            )

            return entry

        except BaseException:
            self._connection.execute(
                "ROLLBACK TO SAVEPOINT manual_fencing_record"
            )

            self._connection.execute(
                "RELEASE SAVEPOINT manual_fencing_record"
            )

            raise

    def append_entry(
        self,
        entry: JournalEntry,
        *,
        expected_revision: int,
        probe_repository=None,
        aggregate_request=None,
        aggregate_history=None,
        aggregate_authorization=None,
        stage_evidence_repository=None,
        stage_evidence=None,
    ) -> JournalEntry:
        entry = _validate_entry(entry)

        if entry.status is JournalStatus.MANUAL_ATTESTED:
            raise JournalConflictError(
                "Atomic manual fencing transaction required"
            )

        if (
            type(expected_revision) is not int
            or not 0 <= expected_revision < 2147483647
        ):
            raise ValueError(
                "Invalid expected revision"
            )

        if entry.revision != expected_revision + 1:
            raise JournalConflictError(
                "Entry revision mismatch"
            )

        operation = entry.operation

        atomic_evidence_write = (
            stage_evidence_repository is not None
            or stage_evidence is not None
        )

        if atomic_evidence_write:
            from app.db.recovery_stage_evidence_repository import (
                RecoveryStageEvidenceRepository,
            )

            if (
                type(stage_evidence_repository)
                    is not RecoveryStageEvidenceRepository
                or stage_evidence is None
                or entry.status is not JournalStatus.VERIFIED
            ):
                raise JournalConflictError(
                    "Invalid atomic stage evidence arguments"
                )

            if (
                stage_evidence_repository._connection
                    is not self._connection
            ):
                raise JournalConflictError(
                    "Evidence connection mismatch"
                )

            stage_evidence_repository._assert_context()

        aggregate_write = (
            operation.stage
                is RecoveryExecutionStage.EXTERNAL_SERVICE
            and entry.status in {
                JournalStatus.RESULT_RECORDED,
                JournalStatus.VERIFIED,
            }
        )

        if aggregate_write:
            from app.core.external_service_probe_authorization import (
                _AggregateAuthorization,
            )

            if type(aggregate_authorization) is not _AggregateAuthorization:
                raise JournalConflictError(
                    "Live aggregate authorization is required"
                )

            from app.db.external_service_probe_journal_repository import (
                ExternalServiceProbeJournalRepository,
            )

            from app.models.external_service_verification import (
                ExternalServiceVerificationRequest,
            )

            if (
                type(probe_repository)
                    is not ExternalServiceProbeJournalRepository
                or type(aggregate_request)
                    is not ExternalServiceVerificationRequest
                or type(aggregate_history) is not tuple
                or not aggregate_history
            ):
                raise JournalConflictError(
                    "Persisted aggregate evidence is required"
                )

            if (
                probe_repository._connection
                    is not self._connection
                or probe_repository._attempt_id
                    != operation.attempt_id
                or probe_repository._lock_acquired_at
                    != operation.lock_acquired_at
            ):
                raise JournalConflictError(
                    "Aggregate repository context mismatch"
                )

            probe_repository._process_lock.assert_owned()

        elif any(
            value is not None
            for value in (
                probe_repository,
                aggregate_request,
                aggregate_history,
                aggregate_authorization,
            )
        ):
            raise JournalConflictError(
                "Unexpected aggregate evidence arguments"
            )

        try:
            with self._transaction(write=True):
                history = self._load_history(
                    operation.operation_id
                )

                if not history:
                    raise JournalConflictError(
                        "Operation does not exist"
                    )

                previous = history[-1]

                if previous.revision != expected_revision:
                    raise JournalConflictError(
                        "Stale journal revision"
                    )

                entry = validate_journal_transition(
                    previous,
                    entry,
                )

                active = aggregate_write or entry.status in {
                    JournalStatus.DISPATCHING,
                    JournalStatus.VERIFIED,
                }

                lock_acquired_at = self._check_context(
                    operation,
                    require_active_stage=active,
                )

                loaded = self._load_operation(
                    operation.operation_id
                )

                if loaded is None or loaded[1] != lock_acquired_at:
                    raise JournalConflictError(
                        "Stored lock generation mismatch"
                    )

                if active:
                    self._check_predecessors(
                        operation,
                        lock_acquired_at=lock_acquired_at,
                    )

                if aggregate_write:
                    confirmed_evidence = (
                        probe_repository
                        ._assert_aggregate_write_evidence(
                            journal_repository=self,
                            request=aggregate_request,
                            expected_status=previous.status,
                            expected_history=aggregate_history,
                            candidate=entry,
                        )
                    )

                    if confirmed_evidence != aggregate_history:
                        raise JournalIntegrityError(
                            "Aggregate evidence confirmation mismatch"
                        )

                    probe_repository._process_lock.assert_owned()

                    aggregate_authorization._consume(
                        journal_repository=self,
                        request=aggregate_request,
                        probe_repository=probe_repository,
                        history=aggregate_history,
                        candidate=entry,
                    )

                self._insert_entry(entry)

                if atomic_evidence_write:
                    stage_evidence_repository._record_in_transaction(
                        entry=entry,
                        evidence=stage_evidence,
                    )

                updated = self._load_history(
                    operation.operation_id
                )

                if updated != (*history, entry):
                    raise JournalIntegrityError(
                        "Journal append readback mismatch"
                    )

                if atomic_evidence_write:
                    stage_evidence_repository._process_lock.assert_owned()

                    if not self._connection.in_transaction:
                        raise JournalIntegrityError(
                            "Atomic evidence transaction was lost"
                        )

                if aggregate_write:
                    probe_repository._process_lock.assert_owned()

                    if not self._connection.in_transaction:
                        raise JournalIntegrityError(
                            "Aggregate write transaction was lost"
                        )

            return entry

        except sqlite3.IntegrityError as exc:
            raise JournalConflictError(
                "Journal persistence conflict"
            ) from exc

    def get_history(
        self,
        operation_id: str,
    ) -> tuple[JournalEntry, ...]:
        _check_identifier(operation_id)

        with self._transaction(write=False):
            return self._load_history(
                operation_id
            )

    def get_latest(
        self,
        operation_id: str,
    ) -> JournalEntry | None:
        history = self.get_history(
            operation_id
        )

        return history[-1] if history else None

    def list_locked_operations(
        self,
    ) -> tuple[JournalEntry, ...]:
        """Return latest entries for the current recovery lock.

        Discovery is bounded to one recovery attempt and five
        recovery stages. An empty result does not authorize
        execution, lock release, or recovery finalization.

        This method performs no infrastructure requests and
        does not modify recovery events or journal entries.
        """

        stage_order = (
            RecoveryExecutionStage.PRIMARY_FENCING,
            RecoveryExecutionStage.CNPG_PROMOTION,
            RecoveryExecutionStage.POSTGRES_WRITE,
            RecoveryExecutionStage.CLOUDFLARE_DNS,
            RecoveryExecutionStage.EXTERNAL_SERVICE,
        )

        with self._transaction(write=False):
            locks = self._connection.execute(
                """
                SELECT event_id, acquired_at
                FROM main.recovery_execution_locks
                WHERE lock_name = ?
                LIMIT 2
                """,
                ("GLOBAL_RECOVERY",),
            ).fetchall()

            if not locks:
                return ()

            if len(locks) != 1:
                raise JournalIntegrityError(
                    "Global recovery lock is ambiguous"
                )

            event_id, raw_acquired_at = locks[0]

            _check_identifier(event_id)

            acquired_at = _parse_timestamp(
                raw_acquired_at
            )

            rows = self._connection.execute(
                """
                SELECT operation_id
                FROM main.recovery_execution_operations
                WHERE event_id = ?
                  AND lock_acquired_at = ?
                ORDER BY operation_id
                LIMIT 6
                """,
                (event_id, raw_acquired_at),
            ).fetchall()

            if len(rows) > len(stage_order):
                raise JournalIntegrityError(
                    "Recovery operation limit exceeded"
                )

            entries = []
            seen_stages = set()
            attempt_id = None

            for row in rows:
                operation_id = row[0]

                _check_identifier(operation_id)

                history = self._load_history(
                    operation_id
                )

                if not history:
                    raise JournalIntegrityError(
                        "Recovery operation history is missing"
                    )

                latest = history[-1]
                operation = latest.operation

                if (
                    operation.operation_id != operation_id
                    or operation.event_id != event_id
                    or operation.lock_acquired_at != acquired_at
                ):
                    raise JournalIntegrityError(
                        "Recovery operation context mismatch"
                    )

                checked_lock = self._check_context(
                    operation,
                    require_active_stage=False,
                )

                if checked_lock != raw_acquired_at:
                    raise JournalIntegrityError(
                        "Recovery lock generation changed"
                    )

                if attempt_id is None:
                    attempt_id = operation.attempt_id

                elif operation.attempt_id != attempt_id:
                    raise JournalIntegrityError(
                        "Multiple recovery attempts detected"
                    )

                if (
                    operation.stage not in stage_order
                    or operation.stage in seen_stages
                ):
                    raise JournalIntegrityError(
                        "Invalid or duplicate recovery stage"
                    )

                seen_stages.add(operation.stage)
                entries.append(latest)

            entries.sort(
                key=lambda entry: stage_order.index(
                    entry.operation.stage
                )
            )

            predecessor_ids = []

            for index, entry in enumerate(entries):
                operation = entry.operation

                if operation.stage is not stage_order[index]:
                    raise JournalIntegrityError(
                        "Recovery stage sequence is incomplete"
                    )

                if (
                    operation.predecessor_operation_ids
                    != tuple(predecessor_ids)
                ):
                    raise JournalIntegrityError(
                        "Recovery predecessor sequence mismatch"
                    )

                if index > 0:
                    previous = entries[index - 1]

                    if previous.status is JournalStatus.MANUAL_ATTESTED:
                        if index != 1:
                            raise JournalIntegrityError(
                                "Manual fencing predecessor position invalid"
                            )

                        try:
                            # Reuse the durable predecessor validation,
                            # including persisted manual evidence.
                            self._check_predecessors(
                                operation,
                                lock_acquired_at=self._check_context(
                                    operation,
                                    require_active_stage=False,
                                ),
                            )

                        except Exception as error:
                            raise JournalIntegrityError(
                                "Durable manual fencing predecessor required"
                            ) from error

                    elif previous.status is not JournalStatus.VERIFIED:
                        raise JournalIntegrityError(
                            "Recovery predecessor is not verified"
                        )

                    if (
                        previous.recorded_at
                        > operation.requested_at
                    ):
                        raise JournalIntegrityError(
                            "Recovery predecessor timestamp mismatch"
                        )

                predecessor_ids.append(
                    operation.operation_id
                )

            return tuple(entries)
