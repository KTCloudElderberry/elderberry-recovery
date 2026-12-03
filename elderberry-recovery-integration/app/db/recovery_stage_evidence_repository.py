"""Persistent stage evidence storage.

Stored evidence is not execution authorization.
"""

import hashlib
import json
import sqlite3

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)

from app.services.recovery_predecessor_evidence import (
    PredecessorEvidence,
    _CONTRACTS,
    _validate_one,
)


class RecoveryStageEvidenceRepository:

    def __init__(self, *, connection, process_lock):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid database connection")

        from app.core.recovery_process_lock import (
            RecoveryProcessLock,
        )

        if type(process_lock) is not RecoveryProcessLock:
            raise TypeError("Invalid process lock")

        self._connection = connection
        self._process_lock = process_lock

    def _assert_context(self):
        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise RuntimeError("Active transaction")

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

    def install_schema(self):
        self._assert_context()

        with self._connection:
            self._connection.execute("""
                CREATE TABLE IF NOT EXISTS
                    recovery_stage_evidence (
                    operation_id TEXT PRIMARY KEY,
                    journal_revision INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    FOREIGN KEY(operation_id)
                        REFERENCES recovery_execution_operations(
                            operation_id
                        )
                )
            """)

    def _latest(self, operation_id):
        row = self._connection.execute("""
            SELECT entry_json
            FROM recovery_execution_journal
            WHERE operation_id = ?
            ORDER BY revision DESC
            LIMIT 1
        """, (operation_id,)).fetchone()

        if row is None:
            raise RuntimeError("Journal entry missing")

        entry = JournalEntry.model_validate_json(row[0])

        if entry.operation.operation_id != operation_id:
            raise RuntimeError("Operation identity mismatch")

        from app.services.recovery_predecessor_status import (
            is_manual_fencing_entry,
        )

        if (
            entry.status is not JournalStatus.VERIFIED
            and not is_manual_fencing_entry(entry)
        ):
            raise RuntimeError("Verified journal required")

        return entry

    @staticmethod
    def _serialize(evidence):
        return json.dumps(
            {
                "request": evidence.request.model_dump(
                    mode="json"
                ),
                "execution": evidence.execution.model_dump(
                    mode="json"
                ),
                "observation": evidence.observation.model_dump(
                    mode="json"
                ),
                "execution_evidence_reference":
                    evidence.execution_evidence_reference,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )

    def _record_in_transaction(
        self,
        *,
        entry,
        evidence,
    ):
        connection = self._connection

        if not connection.in_transaction:
            raise RuntimeError(
                "Active evidence transaction required"
            )

        self._process_lock.assert_owned()

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError(
                "Foreign keys required"
            )

        if type(entry) is not JournalEntry:
            raise TypeError("Invalid journal entry")

        if entry.status is not JournalStatus.VERIFIED:
            raise RuntimeError("Verified journal required")

        validated = _validate_one(
            entry=entry,
            evidence=evidence,
        )

        payload = self._serialize(validated)

        digest = hashlib.sha256(
            payload.encode("utf-8")
        ).hexdigest()

        latest = self._latest(
            entry.operation.operation_id
        )

        if latest != entry:
            raise RuntimeError("Journal changed")

        connection.execute("""
            INSERT INTO recovery_stage_evidence (
                operation_id,
                journal_revision,
                payload_json,
                payload_sha256
            ) VALUES (?, ?, ?, ?)
        """, (
            entry.operation.operation_id,
            entry.revision,
            payload,
            digest,
        ))

        stored = connection.execute("""
            SELECT
                journal_revision,
                payload_json,
                payload_sha256
            FROM recovery_stage_evidence
            WHERE operation_id = ?
        """, (
            entry.operation.operation_id,
        )).fetchone()

        if stored is None or tuple(stored) != (
            entry.revision,
            payload,
            digest,
        ):
            raise RuntimeError(
                "Evidence write readback mismatch"
            )

        if self._latest(
            entry.operation.operation_id
        ) != entry:
            raise RuntimeError(
                "Journal changed during evidence write"
            )

        self._process_lock.assert_owned()

        if not connection.in_transaction:
            raise RuntimeError(
                "Evidence transaction was lost"
            )

    def record(self, *, entry, evidence):
        self._assert_context()

        connection = self._connection

        if connection.in_transaction:
            raise RuntimeError(
                "Standalone evidence transaction required"
            )

        try:
            connection.execute("BEGIN IMMEDIATE")

            self._record_in_transaction(
                entry=entry,
                evidence=evidence,
            )

            connection.commit()

        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

    def _assert_transaction_context(self):
        self._process_lock.assert_owned()

        if not self._connection.in_transaction:
            raise RuntimeError(
                "Active evidence transaction required"
            )

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

    def load(self, operation_id):
        return self._load_evidence(
            operation_id,
            check_context=self._assert_context,
        )

    def _load_in_transaction(self, operation_id):
        return self._load_evidence(
            operation_id,
            check_context=self._assert_transaction_context,
        )

    def _assert_durable_chain_in_transaction(
        self, *, predecessors
    ):
        self._assert_transaction_context()

        if (
            type(predecessors) is not tuple
            or not 1 <= len(predecessors) <= 5
        ):
            raise RuntimeError(
                "Invalid durable predecessor chain"
            )

        validated = []
        seen = []

        for entry in predecessors:
            if (
                type(entry) is not JournalEntry
            ):
                raise RuntimeError(
                    "Invalid durable predecessor journal"
                )

            from app.services.recovery_predecessor_status import (
                is_manual_fencing_entry,
            )

            manual = is_manual_fencing_entry(entry)

            if manual:
                if seen:
                    raise RuntimeError(
                        "Manual fencing must be the first stage"
                    )
            elif (
                entry.status is not JournalStatus.VERIFIED
                or entry.revision != 3
            ):
                raise RuntimeError(
                    "Invalid durable predecessor journal"
                )

            operation = entry.operation
            operation_id = operation.operation_id

            if operation_id in seen:
                raise RuntimeError(
                    "Duplicate durable predecessor"
                )

            if operation.predecessor_operation_ids != tuple(seen):
                raise RuntimeError(
                    "Durable predecessor order mismatch"
                )

            first = predecessors[0].operation

            if (
                operation.event_id != first.event_id
                or operation.incident_id != first.incident_id
                or operation.attempt_id != first.attempt_id
                or operation.lock_acquired_at != first.lock_acquired_at
            ):
                raise RuntimeError(
                    "Durable predecessor context mismatch"
                )

            if self._latest(operation_id) != entry:
                raise RuntimeError(
                    "Durable predecessor journal mismatch"
                )

            evidence = self._load_in_transaction(
                operation_id
            )

            if manual:
                from app.services.recovery_predecessor_status import (
                    validate_completed_predecessor,
                )

                validate_completed_predecessor(
                    entry=entry,
                    manual_evidence=evidence,
                )

                validated.append(evidence)
            else:
                validated.append(
                    _validate_one(
                        entry=entry,
                        evidence=evidence,
                    )
                )

            seen.append(operation_id)

        for entry in predecessors:
            if self._latest(
                entry.operation.operation_id
            ) != entry:
                raise RuntimeError(
                    "Durable predecessor chain changed"
                )

        self._assert_transaction_context()

        return tuple(validated)

    def _load_manual_fencing_evidence(self, entry):
        from app.db.manual_fencing_journal_repository import (
            ManualFencingJournalRepository,
        )

        from app.services.recovery_predecessor_status import (
            validate_completed_predecessor,
        )

        self._process_lock.assert_owned()

        repository = ManualFencingJournalRepository(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        evidence = repository.load(
            entry.operation.operation_id
        )

        repository._assert_active_binding(evidence)

        validate_completed_predecessor(
            entry=entry,
            manual_evidence=evidence,
        )

        if self._latest(
            entry.operation.operation_id
        ) != entry:
            raise RuntimeError(
                "Manual fencing journal changed"
            )

        if repository.load(
            entry.operation.operation_id
        ) != evidence:
            raise RuntimeError(
                "Manual fencing evidence changed"
            )

        repository._assert_active_binding(evidence)

        self._process_lock.assert_owned()

        return evidence

    def _load_evidence(self, operation_id, *, check_context):
        check_context()

        entry = self._latest(operation_id)

        if entry.status is JournalStatus.MANUAL_ATTESTED:
            evidence = self._load_manual_fencing_evidence(
                entry
            )

            check_context()

            return evidence

        row = self._connection.execute("""
            SELECT
                journal_revision,
                payload_json,
                payload_sha256
            FROM recovery_stage_evidence
            WHERE operation_id = ?
        """, (operation_id,)).fetchone()

        if row is None:
            raise RuntimeError(
                "Durable evidence missing; reconciliation required"
            )

        revision, payload, digest = row

        if revision != entry.revision:
            raise RuntimeError("Evidence revision mismatch")

        if hashlib.sha256(
            payload.encode("utf-8")
        ).hexdigest() != digest:
            raise RuntimeError("Evidence checksum mismatch")

        data = json.loads(payload)

        contract = _CONTRACTS.get(entry.operation.stage)

        if contract is None:
            raise RuntimeError("Unsupported evidence stage")

        request_type, execution_type, observation_type, _, _ = (
            contract
        )

        supplied = PredecessorEvidence(
            request=request_type.model_validate(
                data["request"]
            ),
            execution=execution_type.model_validate(
                data["execution"]
            ),
            observation=observation_type.model_validate(
                data["observation"]
            ),
            execution_evidence_reference=data[
                "execution_evidence_reference"
            ],
        )

        validated = _validate_one(
            entry=entry,
            evidence=supplied,
        )

        if self._latest(operation_id) != entry:
            raise RuntimeError("Journal changed during read")

        check_context()

        return validated


    def assert_durable_predecessors(
        self,
        *,
        predecessors,
        evidence,
    ):
        """Require durable evidence matching the supplied chain.

        This validates persistence and metadata only.
        It does not grant execution authority.
        """
        self._assert_context()

        if (
            type(predecessors) is not tuple
            or type(evidence) is not tuple
            or len(predecessors) != len(evidence)
        ):
            raise RuntimeError(
                "Invalid durable predecessor evidence count"
            )

        validated = []
        seen = set()

        for entry, supplied in zip(
            predecessors,
            evidence,
        ):
            if (
                type(entry) is not JournalEntry
            ):
                raise RuntimeError(
                    "Invalid durable predecessor journal"
                )

            from app.services.recovery_predecessor_status import (
                is_manual_fencing_entry,
            )

            manual = is_manual_fencing_entry(entry)

            if manual:
                if seen:
                    raise RuntimeError(
                        "Manual fencing must be the first stage"
                    )
            elif entry.status is not JournalStatus.VERIFIED:
                raise RuntimeError(
                    "Invalid durable predecessor journal"
                )

            operation_id = entry.operation.operation_id

            if operation_id in seen:
                raise RuntimeError(
                    "Duplicate durable predecessor"
                )

            seen.add(operation_id)

            if self._latest(operation_id) != entry:
                raise RuntimeError(
                    "Durable predecessor journal mismatch"
                )

            if manual:
                from app.services.recovery_predecessor_status import (
                    validate_completed_predecessor,
                )

                validate_completed_predecessor(
                    entry=entry,
                    manual_evidence=supplied,
                )

                persisted = self.load(operation_id)

                if persisted != supplied:
                    raise RuntimeError(
                        "Durable manual fencing evidence mismatch"
                    )
            else:
                supplied = _validate_one(
                    entry=entry,
                    evidence=supplied,
                )

                persisted = self.load(operation_id)

                if (
                    self._serialize(persisted)
                    != self._serialize(supplied)
                ):
                    raise RuntimeError(
                        "Durable predecessor evidence mismatch"
                    )

            if self._latest(operation_id) != entry:
                raise RuntimeError(
                    "Durable predecessor journal changed"
                )

            validated.append(persisted)

        for entry in predecessors:
            if self._latest(
                entry.operation.operation_id
            ) != entry:
                raise RuntimeError(
                    "Durable predecessor chain changed"
                )

        self._assert_context()

        return tuple(validated)

