"""Persistent external service observation journal.

This repository does not invoke providers or backends.
Persisted observations do not authorize execution,
retry, finalization, rollback, or lock release.
"""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.db.external_service_probe_journal_schema import (
    REQUIRED_OBJECTS,
    install_external_service_probe_journal_schema,
)

from app.models.external_service_probe_journal import (
    ExternalServiceProbeJournalEntry,
    MAX_PROBE_JOURNAL_BYTES,
    MAX_PROBE_JOURNAL_ENTRIES,
    PROBE_JOURNAL_HASH_VERSION,
    calculate_probe_entry_sha256,
    validate_probe_journal_history,
)

from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
    RecoveryExecutionStage,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)

from app.services.external_service_probe import (
    validate_external_service_probe_result,
)


class ProbeJournalRepositoryError(RuntimeError):
    """External observation persistence failed."""


def _now():
    return datetime.now(timezone.utc)


def _identifier(value, limit=128):
    if (
        type(value) is not str
        or not 1 <= len(value) <= limit
        or value != value.strip()
        or not value.isprintable()
    ):
        raise ProbeJournalRepositoryError(
            "Invalid probe journal identifier"
        )

    return value


def _timestamp(value):
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ProbeJournalRepositoryError(
            "Timezone-aware timestamp required"
        )

    return value.astimezone(
        timezone.utc
    ).isoformat(timespec="microseconds")


def _validate_entry(entry):
    if type(entry) is not ExternalServiceProbeJournalEntry:
        raise ProbeJournalRepositoryError(
            "Invalid probe journal entry type"
        )

    validated = (
        ExternalServiceProbeJournalEntry.model_validate(
            entry.model_dump(mode="python")
        )
    )

    if validated != entry:
        raise ProbeJournalRepositoryError(
            "Probe journal entry changed during validation"
        )

    return validated


class ExternalServiceProbeJournalRepository:
    """Append-only observations for one owned recovery attempt."""

    def __init__(
        self,
        *,
        connection: sqlite3.Connection,
        process_lock: RecoveryProcessLock,
        attempt_id: str,
        lock_acquired_at: datetime,
        expected_provider: str,
    ):
        if not isinstance(
            connection,
            sqlite3.Connection,
        ):
            raise TypeError(
                "SQLite connection is required"
            )

        if type(process_lock) is not RecoveryProcessLock:
            raise TypeError(
                "Recovery process lock is required"
            )

        _identifier(attempt_id)
        _identifier(expected_provider)

        if expected_provider.startswith("internal:"):
            raise ProbeJournalRepositoryError(
                "Internal provider is not permitted"
            )

        _timestamp(lock_acquired_at)

        if lock_acquired_at > _now():
            raise ProbeJournalRepositoryError(
                "Future lock generation is not permitted"
            )

        self._connection = connection
        self._process_lock = process_lock
        self._attempt_id = attempt_id
        self._lock_acquired_at = lock_acquired_at
        self._expected_provider = expected_provider

        self._check_connection()

        self._journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

    def _check_connection(self):
        self._process_lock.assert_owned()

        connection = self._connection

        if connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "An idle dedicated connection is required"
            )

        row = connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if row is None or row[0] != 1:
            raise ProbeJournalRepositoryError(
                "Foreign key enforcement is required"
            )

        row = connection.execute(
            """
            SELECT name
            FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone()

        if row is not None:
            raise ProbeJournalRepositoryError(
                "Temporary schema objects are not allowed"
            )

    def _check_schema(self):
        connection = self._connection

        if not connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "Schema validation requires a transaction"
            )

        objects = {}

        for name, expected_type in REQUIRED_OBJECTS.items():
            row = connection.execute(
                """
                SELECT type
                FROM main.sqlite_master
                WHERE name = ?
                """,
                (name,),
            ).fetchone()

            if row is None or row[0] != expected_type:
                raise ProbeJournalRepositoryError(
                    "Probe journal schema is unavailable"
                )

            objects[name] = row[0]

        if objects != REQUIRED_OBJECTS:
            raise ProbeJournalRepositoryError(
                "Probe journal schema mismatch"
            )

        # Existing objects are required before invoking
        # the schema validator. This repository does not
        # install a missing schema.
        install_external_service_probe_journal_schema(
            connection
        )

    @contextmanager
    def _transaction(self, *, write):
        self._check_connection()

        connection = self._connection

        connection.execute(
            "BEGIN IMMEDIATE" if write else "BEGIN"
        )

        try:
            self._check_schema()

            yield

            self._process_lock.assert_owned()

            connection.commit()

        except BaseException:
            if connection.in_transaction:
                connection.rollback()

            raise

    def _active_dispatch(self, request):
        if type(request) is not ExternalServiceVerificationRequest:
            raise ProbeJournalRepositoryError(
                "External service request is required"
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=self._attempt_id,
            lock_acquired_at=self._lock_acquired_at,
        )

        if operation.stage is not (
            RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise ProbeJournalRepositoryError(
                "External service operation is required"
            )

        history = self._journal._load_history(
            operation.operation_id
        )

        if (
            len(history) != 2
            or history[0].revision != 0
            or history[0].status is not
                JournalStatus.INTENT_RECORDED
            or history[1].revision != 1
            or history[1].status is not
                JournalStatus.DISPATCHING
        ):
            raise ProbeJournalRepositoryError(
                "Active external dispatch is required"
            )

        dispatch = history[-1]

        if dispatch.operation != operation:
            raise ProbeJournalRepositoryError(
                "External operation metadata mismatch"
            )

        lock_generation = self._journal._check_context(
            operation,
            require_active_stage=True,
        )

        loaded = self._journal._load_operation(
            operation.operation_id
        )

        if loaded is None or loaded[1] != lock_generation:
            raise ProbeJournalRepositoryError(
                "Stored lock generation mismatch"
            )

        self._journal._check_predecessors(
            operation,
            lock_acquired_at=lock_generation,
        )

        if dispatch.recorded_at > _now():
            raise ProbeJournalRepositoryError(
                "Dispatch timestamp is in the future"
            )

        return dispatch

    def _check_entry_context(
        self,
        entry,
        *,
        request,
        dispatch,
    ):
        if (
            entry.operation != dispatch.operation
            or entry.probe.request != request
            or entry.dispatch_recorded_at
                != dispatch.recorded_at
            or entry.probe.provider
                != self._expected_provider
        ):
            raise ProbeJournalRepositoryError(
                "Probe observation context mismatch"
            )

        if entry.recorded_at > _now():
            raise ProbeJournalRepositoryError(
                "Probe recording timestamp is in the future"
            )

    def _row_values(self, entry):
        return (
            entry.operation.operation_id,
            entry.sequence,
            entry.probe.probe_id,
            entry.probe.provider,
            entry.probe.evidence_reference,
            _timestamp(entry.probe.started_at),
            _timestamp(entry.probe.checked_at),
            _timestamp(entry.recorded_at),
            PROBE_JOURNAL_HASH_VERSION,
            calculate_probe_entry_sha256(entry),
            entry.previous_entry_sha256,
        )

    def _load_history(
        self,
        *,
        request,
        dispatch,
    ):
        rows = self._connection.execute(
            """
            SELECT
                operation_id,
                sequence,
                probe_id,
                provider,
                evidence_reference,
                started_at,
                checked_at,
                recorded_at,
                hash_version,
                entry_sha256,
                previous_entry_sha256,
                entry_json
            FROM main.recovery_external_service_probes
            WHERE operation_id = ?
            ORDER BY sequence ASC
            LIMIT ?
            """,
            (
                request.operation_id,
                MAX_PROBE_JOURNAL_ENTRIES + 1,
            ),
        ).fetchall()

        if len(rows) > MAX_PROBE_JOURNAL_ENTRIES:
            raise ProbeJournalRepositoryError(
                "Probe journal history exceeds limit"
            )

        entries = []

        for row in rows:
            raw = row[11]

            if (
                type(raw) is not str
                or not 1 <= len(raw.encode("utf-8"))
                    <= MAX_PROBE_JOURNAL_BYTES
            ):
                raise ProbeJournalRepositoryError(
                    "Invalid stored probe journal payload"
                )

            entry = (
                ExternalServiceProbeJournalEntry
                .model_validate_json(raw)
            )

            entry = _validate_entry(entry)

            self._check_entry_context(
                entry,
                request=request,
                dispatch=dispatch,
            )

            if tuple(row[:11]) != self._row_values(entry):
                raise ProbeJournalRepositoryError(
                    "Stored probe metadata or digest mismatch"
                )

            if (
                type(row[1]) is not int
                or type(row[8]) is not int
            ):
                raise ProbeJournalRepositoryError(
                    "Invalid stored probe integer metadata"
                )

            entries.append(entry)

        return validate_probe_journal_history(
            tuple(entries)
        )

    def get_history(
        self,
        *,
        request: ExternalServiceVerificationRequest,
    ) -> tuple[ExternalServiceProbeJournalEntry, ...]:
        """Read complete observations for an active dispatch."""

        with self._transaction(write=False):
            dispatch = self._active_dispatch(request)

            history = self._load_history(
                request=request,
                dispatch=dispatch,
            )

            if self._active_dispatch(request) != dispatch:
                raise ProbeJournalRepositoryError(
                    "Dispatch changed during probe history read"
                )

            return history

    def _aggregate_dispatch(
        self,
        request,
        *,
        expected_status,
    ):
        """Validate an owned aggregate observation context."""

        if type(request) is not ExternalServiceVerificationRequest:
            raise ProbeJournalRepositoryError(
                "External service request is required"
            )

        if (
            type(expected_status) is not JournalStatus
            or expected_status not in (
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
            )
        ):
            raise ProbeJournalRepositoryError(
                "Invalid aggregate journal status"
            )

        operation = build_journal_operation(
            request=request,
            attempt_id=self._attempt_id,
            lock_acquired_at=self._lock_acquired_at,
        )

        if operation.stage is not (
            RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise ProbeJournalRepositoryError(
                "External service operation is required"
            )

        history = self._journal._load_history(
            operation.operation_id
        )

        expected_length = (
            2
            if expected_status is JournalStatus.DISPATCHING
            else 3
        )

        if (
            len(history) != expected_length
            or history[0].revision != 0
            or history[0].status is not
                JournalStatus.INTENT_RECORDED
            or history[1].revision != 1
            or history[1].status is not
                JournalStatus.DISPATCHING
            or history[-1].status is not expected_status
            or history[-1].revision != expected_length - 1
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate journal context mismatch"
            )

        if any(
            entry.operation != operation
            for entry in history
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate operation metadata mismatch"
            )

        lock_generation = self._journal._check_context(
            operation,
            require_active_stage=True,
        )

        loaded = self._journal._load_operation(
            operation.operation_id
        )

        if (
            loaded is None
            or loaded[0] != operation
            or loaded[1] != lock_generation
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate lock generation mismatch"
            )

        self._journal._check_predecessors(
            operation,
            lock_acquired_at=lock_generation,
        )

        current = _now()

        deadline = (
            request.requested_at
            + timedelta(
                seconds=request.verification_window_seconds
            )
        )

        if not (
            request.requested_at
            <= history[0].recorded_at
            <= history[1].recorded_at
            <= history[-1].recorded_at
            <= current
            < deadline
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate verification window expired"
            )

        if current - request.requested_at > timedelta(
            seconds=30
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate request is stale"
            )

        self._process_lock.assert_owned()

        return history

    def get_aggregate_history(
        self,
        *,
        request: ExternalServiceVerificationRequest,
        expected_status: JournalStatus,
    ) -> tuple[ExternalServiceProbeJournalEntry, ...]:
        """Read persisted observations without granting authority.

        Only DISPATCHING and RESULT_RECORDED are accepted.
        The existing probe append path remains unchanged.
        """

        with self._transaction(write=False):
            journal_history = self._aggregate_dispatch(
                request,
                expected_status=expected_status,
            )

            dispatch = journal_history[1]

            history = self._load_history(
                request=request,
                dispatch=dispatch,
            )

            if not history:
                raise ProbeJournalRepositoryError(
                    "Persisted aggregate observations required"
                )

            if expected_status is JournalStatus.RESULT_RECORDED:
                result = journal_history[-1]

                if any(
                    entry.recorded_at > result.recorded_at
                    for entry in history
                ):
                    raise ProbeJournalRepositoryError(
                        "Probe recorded after aggregate result"
                    )

            confirmed = self._aggregate_dispatch(
                request,
                expected_status=expected_status,
            )

            if confirmed != journal_history:
                raise ProbeJournalRepositoryError(
                    "Aggregate journal changed during read"
                )

            self._process_lock.assert_owned()

            return history

    def _assert_aggregate_write_evidence(
        self,
        *,
        journal_repository,
        request,
        expected_status,
        expected_history,
        candidate,
    ):
        """Validate persisted evidence inside an existing transaction.

        The caller owns the transaction boundary. This method
        neither begins nor commits nor rolls back a transaction.
        It does not grant execution or finalization authority.
        """
        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalExecutionOutcome,
        )

        self._process_lock.assert_owned()

        connection = self._connection

        if (
            type(journal_repository)
                is not RecoveryExecutionJournalRepository
            or journal_repository._connection
                is not connection
            or self._journal._connection
                is not connection
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate write connection mismatch"
            )

        if not connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "Existing journal transaction required"
            )

        row = connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()

        if row is None or row[0] != 1:
            raise ProbeJournalRepositoryError(
                "Foreign key enforcement is required"
            )

        row = connection.execute(
            """
            SELECT name
            FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
            """
        ).fetchone()

        if row is not None:
            raise ProbeJournalRepositoryError(
                "Temporary schema objects are not allowed"
            )

        if type(candidate) is not JournalEntry:
            raise ProbeJournalRepositoryError(
                "Invalid aggregate journal candidate"
            )

        if (
            type(expected_status) is not JournalStatus
            or expected_status not in (
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
            )
        ):
            raise ProbeJournalRepositoryError(
                "Invalid aggregate write status"
            )

        if (
            type(expected_history) is not tuple
            or not 1 <= len(expected_history)
                <= MAX_PROBE_JOURNAL_ENTRIES
        ):
            raise ProbeJournalRepositoryError(
                "Complete aggregate evidence is required"
            )

        validate_probe_journal_history(expected_history)

        self._check_schema()

        journal_history = self._aggregate_dispatch(
            request,
            expected_status=expected_status,
        )

        previous = journal_history[-1]

        dispatch = journal_history[1]

        next_status = (
            JournalStatus.RESULT_RECORDED
            if expected_status is JournalStatus.DISPATCHING
            else JournalStatus.VERIFIED
        )

        if (
            candidate.operation != previous.operation
            or candidate.status is not next_status
            or candidate.revision != previous.revision + 1
            or candidate.outcome
                is not JournalExecutionOutcome.PROBE_RECORDED
            or candidate.executor != self._expected_provider
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate write candidate mismatch"
            )

        history = self._load_history(
            request=request,
            dispatch=dispatch,
        )

        if not history or history != expected_history:
            raise ProbeJournalRepositoryError(
                "Persisted aggregate evidence changed"
            )

        if any(
            entry.operation != candidate.operation
            or entry.dispatch_recorded_at
                != dispatch.recorded_at
            or entry.recorded_at > candidate.recorded_at
            for entry in history
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate evidence metadata mismatch"
            )

        if expected_status is JournalStatus.RESULT_RECORDED:
            if any(
                entry.recorded_at > previous.recorded_at
                for entry in history
            ):
                raise ProbeJournalRepositoryError(
                    "Probe recorded after aggregate result"
                )

        last_probe = history[-1].probe

        if (
            last_probe.successful is not True
            or candidate.execution_completed_at
                != last_probe.checked_at
            or candidate.execution_evidence_reference
                != last_probe.evidence_reference
        ):
            raise ProbeJournalRepositoryError(
                "Aggregate result metadata mismatch"
            )

        required = request.required_consecutive_successes

        if (
            len(history) < required
            or any(
                entry.probe.successful is not True
                for entry in history[-required:]
            )
        ):
            raise ProbeJournalRepositoryError(
                "Insufficient persisted successful probes"
            )

        current = _now()

        if not (
            previous.recorded_at
            <= candidate.recorded_at
            <= current
        ):
            raise ProbeJournalRepositoryError(
                "Invalid aggregate candidate timestamp"
            )

        if next_status is JournalStatus.VERIFIED:
            if (
                candidate.verifier == candidate.executor
                or not candidate.verification_evidence_reference
                or any(
                    entry.probe.evidence_reference
                    == candidate.verification_evidence_reference
                    for entry in history
                )
                or candidate.verified_at is None
                or not (
                    previous.recorded_at
                    <= candidate.verified_at
                    <= candidate.recorded_at
                )
                or current - candidate.verified_at
                    > timedelta(seconds=30)
            ):
                raise ProbeJournalRepositoryError(
                    "Invalid independent aggregate evidence"
                )

        confirmed = self._aggregate_dispatch(
            request,
            expected_status=expected_status,
        )

        if confirmed != journal_history:
            raise ProbeJournalRepositoryError(
                "Aggregate journal context changed"
            )

        self._process_lock.assert_owned()

        if not connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "Aggregate transaction was lost"
            )

        return history



    @classmethod
    def read_completed_probe_history(
        cls, *, connection, candidate
    ):
        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalExecutionOutcome,
        )
        from app.db.recovery_request_store import (
            load_request_json,
        )
        from app.services.recovery_execution_journal import (
            restore_journal_request,
        )

        if type(candidate) is not JournalEntry:
            raise ProbeJournalRepositoryError(
                "Verified external journal required"
            )

        operation = candidate.operation

        history = (
            RecoveryExecutionJournalRepository
            .read_completed_history(
                connection=connection,
                operation_id=operation.operation_id,
            )
        )

        if (
            history[-1] != candidate
            or operation.stage is not
                RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise ProbeJournalRepositoryError(
                "External completion mismatch"
            )

        self = object.__new__(cls)
        self._connection = connection
        self._expected_provider = candidate.executor

        _identifier(self._expected_provider)

        if self._expected_provider.startswith("internal:"):
            raise ProbeJournalRepositoryError(
                "Internal provider forbidden"
            )

        self._journal = object.__new__(
            RecoveryExecutionJournalRepository
        )
        self._journal._connection = connection

        for name, expected_type in REQUIRED_OBJECTS.items():
            row = connection.execute("""
                SELECT type FROM main.sqlite_master
                WHERE name = ?
            """, (name,)).fetchone()

            if row is None or row[0] != expected_type:
                raise ProbeJournalRepositoryError(
                    "Probe journal schema unavailable"
                )

        request = restore_journal_request(
            operation=operation,
            request_json=load_request_json(
                connection,
                operation_id=operation.operation_id,
            ),
        )

        history = self._journal._load_history(
            operation.operation_id
        )

        if (
            len(history) != 4
            or tuple(e.revision for e in history)
                != (0, 1, 2, 3)
            or tuple(e.status for e in history) != (
                JournalStatus.INTENT_RECORDED,
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
                JournalStatus.VERIFIED,
            )
            or history[-1] != candidate
            or any(e.operation != operation for e in history)
        ):
            raise ProbeJournalRepositoryError(
                "Finalization journal history mismatch"
            )

        dispatch = history[1]
        result = history[2]

        probes = self._load_history(
            request=request,
            dispatch=dispatch,
        )

        required = request.required_consecutive_successes

        if (
            len(probes) < required
            or any(
                entry.probe.successful is not True
                for entry in probes[-required:]
            )
        ):
            raise ProbeJournalRepositoryError(
                "Insufficient successful finalization probes"
            )

        last = probes[-1].probe

        for entry in (result, candidate):
            if (
                entry.outcome is not
                    JournalExecutionOutcome.PROBE_RECORDED
                or entry.executor != self._expected_provider
                or entry.execution_completed_at
                    != last.checked_at
                or entry.execution_evidence_reference
                    != last.evidence_reference
            ):
                raise ProbeJournalRepositoryError(
                    "Aggregate execution evidence mismatch"
                )

        if (
            not candidate.verifier
            or candidate.verifier == candidate.executor
            or candidate.verifier.startswith("internal:")
            or not candidate.verification_evidence_reference
            or any(
                entry.probe.evidence_reference
                    == candidate.verification_evidence_reference
                for entry in probes
            )
            or any(
                entry.recorded_at > result.recorded_at
                for entry in probes
            )
        ):
            raise ProbeJournalRepositoryError(
                "Independent finalization evidence mismatch"
            )

        deadline = request.requested_at + timedelta(
            seconds=request.verification_window_seconds
        )

        if (
            candidate.verified_at is None
            or not (
                request.requested_at
                <= history[0].recorded_at
                <= dispatch.recorded_at
                <= last.checked_at
                <= result.recorded_at
                <= candidate.verified_at
                <= candidate.recorded_at
                < deadline
            )
            or candidate.recorded_at > _now()
            or candidate.recorded_at - candidate.verified_at
                > timedelta(seconds=30)
            or candidate.recorded_at - request.requested_at
                > timedelta(seconds=30)
        ):
            raise ProbeJournalRepositoryError(
                "Historical finalization timing mismatch"
            )

        if self._journal._load_history(
            operation.operation_id
        ) != history:
            raise ProbeJournalRepositoryError(
                "Historical journal changed"
            )

        if self._load_history(
            request=request,
            dispatch=dispatch,
        ) != probes:
            raise ProbeJournalRepositoryError(
                "Historical probes changed"
            )

        return probes

    def _assert_finalization_evidence_in_transaction(
        self, *, candidate
    ):
        from app.models.recovery_execution_journal import (
            JournalEntry,
            JournalExecutionOutcome,
        )
        from app.db.recovery_request_store import (
            load_request_json,
        )
        from app.services.recovery_execution_journal import (
            restore_journal_request,
        )

        self._process_lock.assert_owned()
        connection = self._connection

        if not connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "Finalization transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise ProbeJournalRepositoryError(
                "Foreign keys required"
            )

        if connection.execute("""
            SELECT name FROM temp.sqlite_master
            WHERE type IN ('table', 'view', 'trigger')
            LIMIT 1
        """).fetchone() is not None:
            raise ProbeJournalRepositoryError(
                "Temporary schema objects forbidden"
            )

        if (
            type(candidate) is not JournalEntry
            or candidate.status is not JournalStatus.VERIFIED
            or candidate.revision != 3
            or candidate.operation.stage is not
                RecoveryExecutionStage.EXTERNAL_SERVICE
        ):
            raise ProbeJournalRepositoryError(
                "Verified external service journal required"
            )

        operation = candidate.operation

        if (
            operation.attempt_id != self._attempt_id
            or operation.lock_acquired_at
                != self._lock_acquired_at
            or candidate.executor != self._expected_provider
        ):
            raise ProbeJournalRepositoryError(
                "Finalization identity mismatch"
            )

        self._check_schema()

        generation = self._journal._check_context(
            operation,
            require_active_stage=True,
        )

        stored = self._journal._load_operation(
            operation.operation_id
        )

        if stored != (operation, generation):
            raise ProbeJournalRepositoryError(
                "Finalization operation mismatch"
            )

        self._journal._check_predecessors(
            operation,
            lock_acquired_at=generation,
        )

        request = restore_journal_request(
            operation=operation,
            request_json=load_request_json(
                connection,
                operation_id=operation.operation_id,
            ),
        )

        history = self._journal._load_history(
            operation.operation_id
        )

        if (
            len(history) != 4
            or tuple(e.revision for e in history)
                != (0, 1, 2, 3)
            or tuple(e.status for e in history) != (
                JournalStatus.INTENT_RECORDED,
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
                JournalStatus.VERIFIED,
            )
            or history[-1] != candidate
            or any(e.operation != operation for e in history)
        ):
            raise ProbeJournalRepositoryError(
                "Finalization journal history mismatch"
            )

        dispatch = history[1]
        result = history[2]

        probes = self._load_history(
            request=request,
            dispatch=dispatch,
        )

        required = request.required_consecutive_successes

        if (
            len(probes) < required
            or any(
                entry.probe.successful is not True
                for entry in probes[-required:]
            )
        ):
            raise ProbeJournalRepositoryError(
                "Insufficient successful finalization probes"
            )

        last = probes[-1].probe

        for entry in (result, candidate):
            if (
                entry.outcome is not
                    JournalExecutionOutcome.PROBE_RECORDED
                or entry.executor != self._expected_provider
                or entry.execution_completed_at
                    != last.checked_at
                or entry.execution_evidence_reference
                    != last.evidence_reference
            ):
                raise ProbeJournalRepositoryError(
                    "Aggregate execution evidence mismatch"
                )

        if (
            not candidate.verifier
            or candidate.verifier == candidate.executor
            or candidate.verifier.startswith("internal:")
            or not candidate.verification_evidence_reference
            or any(
                entry.probe.evidence_reference
                    == candidate.verification_evidence_reference
                for entry in probes
            )
            or any(
                entry.recorded_at > result.recorded_at
                for entry in probes
            )
        ):
            raise ProbeJournalRepositoryError(
                "Independent finalization evidence mismatch"
            )

        current = _now()

        deadline = request.requested_at + timedelta(
            seconds=request.verification_window_seconds
        )

        if (
            candidate.verified_at is None
            or not (
                request.requested_at
                <= history[0].recorded_at
                <= dispatch.recorded_at
                <= last.checked_at
                <= result.recorded_at
                <= candidate.verified_at
                <= candidate.recorded_at
                <= current
                < deadline
            )
            or current - candidate.verified_at
                > timedelta(seconds=30)
            or current - request.requested_at
                > timedelta(seconds=30)
        ):
            raise ProbeJournalRepositoryError(
                "Finalization evidence expired"
            )

        if self._journal._load_history(
            operation.operation_id
        ) != history:
            raise ProbeJournalRepositoryError(
                "Finalization journal changed"
            )

        if self._load_history(
            request=request,
            dispatch=dispatch,
        ) != probes:
            raise ProbeJournalRepositoryError(
                "Finalization probe history changed"
            )

        self._process_lock.assert_owned()

        if not connection.in_transaction:
            raise ProbeJournalRepositoryError(
                "Finalization transaction lost"
            )

        return probes

    def append_entry(
        self,
        entry: ExternalServiceProbeJournalEntry,
        *,
        expected_sequence: int,
    ) -> ExternalServiceProbeJournalEntry:
        """Persist an observation without granting authority."""

        entry = _validate_entry(entry)

        if (
            type(expected_sequence) is not int
            or not 1 <= expected_sequence
                <= MAX_PROBE_JOURNAL_ENTRIES
            or entry.sequence != expected_sequence
        ):
            raise ProbeJournalRepositoryError(
                "Invalid expected probe sequence"
            )

        request = entry.probe.request

        try:
            with self._transaction(write=True):
                dispatch = self._active_dispatch(request)

                self._check_entry_context(
                    entry,
                    request=request,
                    dispatch=dispatch,
                )

                history = self._load_history(
                    request=request,
                    dispatch=dispatch,
                )

                if len(history) + 1 != expected_sequence:
                    raise ProbeJournalRepositoryError(
                        "Stale probe journal sequence"
                    )

                validated_probe = (
                    validate_external_service_probe_result(
                        request=request,
                        probe_id=entry.probe.probe_id,
                        result=entry.probe,
                        expected_provider=(
                            self._expected_provider
                        ),
                    )
                )

                if (
                    validated_probe != entry.probe
                    or validated_probe.provider
                        != self._expected_provider
                ):
                    raise ProbeJournalRepositoryError(
                        "Probe observation validation failed"
                    )

                current = _now()

                deadline = (
                    request.requested_at
                    + timedelta(
                        seconds=(
                            request.verification_window_seconds
                        )
                    )
                )

                if not (
                    entry.probe.checked_at
                    <= entry.recorded_at
                    <= current
                    < deadline
                ):
                    raise ProbeJournalRepositoryError(
                        "Probe persistence window expired"
                    )

                if current - entry.recorded_at > timedelta(
                    seconds=30
                ):
                    raise ProbeJournalRepositoryError(
                        "Probe journal entry is stale"
                    )

                expected_history = (
                    validate_probe_journal_history(
                        (*history, entry)
                    )
                )

                raw = entry.model_dump_json()

                if not (
                    1 <= len(raw.encode("utf-8"))
                    <= MAX_PROBE_JOURNAL_BYTES
                ):
                    raise ProbeJournalRepositoryError(
                        "Probe journal payload exceeds limit"
                    )

                self._process_lock.assert_owned()

                if self._active_dispatch(request) != dispatch:
                    raise ProbeJournalRepositoryError(
                        "Dispatch changed before probe append"
                    )

                self._connection.execute(
                    """
                    INSERT INTO
                        main.recovery_external_service_probes
                    (
                        operation_id,
                        sequence,
                        probe_id,
                        provider,
                        evidence_reference,
                        started_at,
                        checked_at,
                        recorded_at,
                        hash_version,
                        entry_sha256,
                        previous_entry_sha256,
                        entry_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (*self._row_values(entry), raw),
                )

                updated = self._load_history(
                    request=request,
                    dispatch=dispatch,
                )

                if updated != expected_history:
                    raise ProbeJournalRepositoryError(
                        "Probe journal append readback mismatch"
                    )

                if self._active_dispatch(request) != dispatch:
                    raise ProbeJournalRepositoryError(
                        "Dispatch changed during probe append"
                    )

                finished_at = _now()

                if not current <= finished_at < deadline:
                    raise ProbeJournalRepositoryError(
                        "Probe persistence time limit exceeded"
                    )

            return entry

        except sqlite3.IntegrityError as exc:
            raise ProbeJournalRepositoryError(
                "Probe journal persistence conflict"
            ) from exc
