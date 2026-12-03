"""Durable CNPG reentry approval metadata storage."""

from datetime import datetime, timezone

from app.models.cnpg_reentry_approval import (
    CNPGReentryApproval,
)
from app.services.cnpg_reentry_context import (
    inspect_reentry_context,
)


class CNPGReentryApprovalRepository:

    def __init__(self, *, connection):
        self._connection = connection

    def initialize_schema(self):
        conn = self._connection

        if conn.in_transaction:
            raise PermissionError("Idle connection required")

        conn.executescript("""
            CREATE TABLE IF NOT EXISTS cnpg_reentry_approvals (
                approval_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                incident_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                lock_acquired_at TEXT NOT NULL,
                approved_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                FOREIGN KEY (operation_id)
                    REFERENCES recovery_execution_operations(
                        operation_id
                    )
            );

            CREATE INDEX IF NOT EXISTS
                cnpg_reentry_approval_operation_idx
            ON cnpg_reentry_approvals (
                operation_id, approved_at
            );

            CREATE TABLE IF NOT EXISTS
                cnpg_reentry_approval_consumptions (
                    operation_id TEXT PRIMARY KEY,
                    approval_id TEXT NOT NULL UNIQUE,
                    consumed_at TEXT NOT NULL,
                    FOREIGN KEY (operation_id)
                        REFERENCES recovery_execution_operations(
                            operation_id
                        ),
                    FOREIGN KEY (approval_id)
                        REFERENCES cnpg_reentry_approvals(
                            approval_id
                        )
                );

            CREATE TRIGGER IF NOT EXISTS
                cnpg_reentry_consumptions_no_update
            BEFORE UPDATE ON cnpg_reentry_approval_consumptions
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable approval consumption'
                );
            END;

            CREATE TRIGGER IF NOT EXISTS
                cnpg_reentry_consumptions_no_delete
            BEFORE DELETE ON cnpg_reentry_approval_consumptions
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable approval consumption'
                );
            END;

            CREATE TRIGGER IF NOT EXISTS
                cnpg_reentry_approvals_no_update
            BEFORE UPDATE ON cnpg_reentry_approvals
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable reentry approval'
                );
            END;

            CREATE TRIGGER IF NOT EXISTS
                cnpg_reentry_approvals_no_delete
            BEFORE DELETE ON cnpg_reentry_approvals
            BEGIN
                SELECT RAISE(
                    ABORT, 'Immutable reentry approval'
                );
            END;
        """)

    def record(self, *, approval):
        if type(approval) is not CNPGReentryApproval:
            raise TypeError("Invalid approval model")

        approval = CNPGReentryApproval.model_validate(
            approval.model_dump()
        )

        conn = self._connection

        if conn.in_transaction:
            raise PermissionError("Idle connection required")

        if conn.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys required")

        context = inspect_reentry_context(
            connection=conn
        )

        for field in (
            "event_id",
            "incident_id",
            "attempt_id",
            "operation_id",
        ):
            if str(getattr(approval, field)) != context[field]:
                raise PermissionError("Approval identity mismatch")

        if approval.lock_acquired_at != datetime.fromisoformat(
            context["lock_acquired_at"]
        ):
            raise PermissionError("Approval lock mismatch")

        if approval.original_requested_at != datetime.fromisoformat(
            context["requested_at"]
        ):
            raise PermissionError("Original request mismatch")

        now = datetime.now(timezone.utc)

        if not approval.approved_at <= now < approval.expires_at:
            raise PermissionError("Approval expired or future-dated")

        conn.execute("BEGIN IMMEDIATE")

        try:
            row = conn.execute("""
                SELECT e.status,
                       e.incident_status,
                       e.failure_type,
                       e.reason,
                       e.incident_id,
                       l.acquired_at
                FROM recovery_events AS e
                JOIN recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = 'GLOBAL_RECOVERY'
            """, (str(approval.event_id),)).fetchone()

            if (
                row is None
                or tuple(row[:5]) != (
                    "HOLD",
                    "OPEN",
                    "SITE_OUTAGE",
                    "SUCCESSOR_EXECUTION_REVIEW_REQUIRED",
                    str(approval.incident_id),
                )
                or datetime.fromisoformat(row[5])
                    != approval.lock_acquired_at
            ):
                raise PermissionError("Recovery context changed")

            rows = conn.execute("""
                SELECT revision, status
                FROM recovery_execution_journal
                WHERE operation_id = ?
                ORDER BY revision
            """, (str(approval.operation_id),)).fetchall()

            if [tuple(r) for r in rows] != [
                (0, "INTENT_RECORDED")
            ]:
                raise PermissionError("Execution history changed")

            table = conn.execute("""
                SELECT type FROM sqlite_master
                WHERE name = 'cnpg_live_submissions'
            """).fetchone()

            if table is not None:
                if table[0] != "table":
                    raise PermissionError("Invalid submission storage")

                if conn.execute("""
                    SELECT COUNT(*)
                    FROM cnpg_live_submissions
                    WHERE operation_id = ?
                """, (str(approval.operation_id),)).fetchone()[0]:
                    raise PermissionError("Existing submission")

            if not (
                approval.approved_at
                <= datetime.now(timezone.utc)
                < approval.expires_at
            ):
                raise PermissionError("Approval expired")

            from app.services.cnpg_reentry_approval_policy import (
                assess_approval,
            )

            consumed = conn.execute("""
                SELECT COUNT(*)
                FROM cnpg_reentry_approval_consumptions
                WHERE operation_id = ?
            """, (str(approval.operation_id),)).fetchone()[0]

            if consumed:
                raise PermissionError("Approval already consumed")

            previous = self.load(
                operation_id=str(approval.operation_id)
            )

            if previous is not None:
                decision = assess_approval(
                    approval=previous,
                    context=context,
                    consumed=False,
                )

                if decision["replacement_candidate"] is not True:
                    raise PermissionError(
                        "Previous approval is not replaceable"
                    )

                if approval.approved_at < previous.expires_at:
                    raise PermissionError(
                        "Overlapping approval lifetime"
                    )

            conn.execute("""
                INSERT INTO cnpg_reentry_approvals (
                    approval_id,
                    operation_id,
                    event_id,
                    incident_id,
                    attempt_id,
                    lock_acquired_at,
                    approved_at,
                    expires_at,
                    payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                str(approval.approval_id),
                str(approval.operation_id),
                str(approval.event_id),
                str(approval.incident_id),
                str(approval.attempt_id),
                approval.lock_acquired_at.isoformat(),
                approval.approved_at.isoformat(),
                approval.expires_at.isoformat(),
                approval.model_dump_json(),
            ))

            recorded = self.load(
                operation_id=str(approval.operation_id)
            )

            if recorded != approval:
                raise RuntimeError("Approval readback mismatch")

            conn.commit()

        except BaseException:
            conn.rollback()
            raise

        return recorded

    def load(self, *, operation_id):
        row = self._connection.execute("""
            SELECT approval_id, operation_id,
                   event_id, incident_id, attempt_id,
                   lock_acquired_at, approved_at,
                   expires_at, payload_json
            FROM cnpg_reentry_approvals
            WHERE operation_id = ?
            ORDER BY rowid DESC
            LIMIT 1
        """, (operation_id,)).fetchone()

        if row is None:
            return None

        approval = CNPGReentryApproval.model_validate_json(
            row[8]
        )

        expected = (
            str(approval.approval_id),
            str(approval.operation_id),
            str(approval.event_id),
            str(approval.incident_id),
            str(approval.attempt_id),
            approval.lock_acquired_at.isoformat(),
            approval.approved_at.isoformat(),
            approval.expires_at.isoformat(),
        )

        if tuple(row[:8]) != expected:
            raise PermissionError("Approval storage mismatch")

        return approval


    def consume(self, *, operation_id, approval_id):
        """Consume approval metadata without authorizing execution."""

        from app.services.cnpg_reentry_approval_policy import (
            assess_approval,
        )

        conn = self._connection

        if conn.in_transaction:
            raise PermissionError("Idle connection required")

        if conn.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys required")

        context = inspect_reentry_context(
            connection=conn,
        )

        if context["operation_id"] != operation_id:
            raise PermissionError("Operation mismatch")

        conn.execute("BEGIN IMMEDIATE")

        try:
            approval = self.load(
                operation_id=operation_id,
            )

            if approval is None:
                raise PermissionError("Approval missing")

            if str(approval.approval_id) != approval_id:
                raise PermissionError("Approval identity mismatch")

            row = conn.execute("""
                SELECT e.status,
                       e.incident_status,
                       e.failure_type,
                       e.reason,
                       e.incident_id,
                       l.acquired_at
                FROM main.recovery_events AS e
                JOIN main.recovery_execution_locks AS l
                  ON l.event_id = e.event_id
                WHERE e.event_id = ?
                  AND l.lock_name = 'GLOBAL_RECOVERY'
            """, (str(approval.event_id),)).fetchone()

            if (
                row is None
                or tuple(row[:5]) != (
                    "HOLD",
                    "OPEN",
                    "SITE_OUTAGE",
                    "SUCCESSOR_EXECUTION_REVIEW_REQUIRED",
                    str(approval.incident_id),
                )
                or datetime.fromisoformat(row[5])
                    != approval.lock_acquired_at
            ):
                raise PermissionError("Recovery context changed")

            rows = conn.execute("""
                SELECT revision, status
                FROM main.recovery_execution_journal
                WHERE operation_id = ?
                ORDER BY revision
            """, (operation_id,)).fetchall()

            if [tuple(r) for r in rows] != [
                (0, "INTENT_RECORDED")
            ]:
                raise PermissionError("Execution history changed")

            table = conn.execute("""
                SELECT type
                FROM main.sqlite_master
                WHERE name = 'cnpg_live_submissions'
            """).fetchone()

            if table is not None:
                if table[0] != "table":
                    raise PermissionError("Invalid submission storage")

                if conn.execute("""
                    SELECT COUNT(*)
                    FROM main.cnpg_live_submissions
                    WHERE operation_id = ?
                """, (operation_id,)).fetchone()[0]:
                    raise PermissionError("Existing submission")

            consumed = conn.execute("""
                SELECT COUNT(*)
                FROM main.cnpg_reentry_approval_consumptions
                WHERE operation_id = ?
            """, (operation_id,)).fetchone()[0]

            now = datetime.now(timezone.utc)

            decision = assess_approval(
                approval=approval,
                context=context,
                consumed=bool(consumed),
                now=now,
            )

            if decision["consumption_candidate"] is not True:
                raise PermissionError("Approval not consumable")

            conn.execute("""
                INSERT INTO cnpg_reentry_approval_consumptions (
                    operation_id,
                    approval_id,
                    consumed_at
                ) VALUES (?, ?, ?)
            """, (
                operation_id,
                approval_id,
                now.isoformat(),
            ))

            saved = conn.execute("""
                SELECT approval_id, consumed_at
                FROM main.cnpg_reentry_approval_consumptions
                WHERE operation_id = ?
            """, (operation_id,)).fetchone()

            if (
                saved is None
                or tuple(saved) != (
                    approval_id,
                    now.isoformat(),
                )
            ):
                raise RuntimeError("Consumption readback mismatch")

            if datetime.now(timezone.utc) >= approval.expires_at:
                raise PermissionError("Approval expired")

            conn.commit()

        except BaseException:
            conn.rollback()
            raise

        return {
            "operation_id": operation_id,
            "approval_id": approval_id,
            "consumed_at": now.isoformat(),
            "consumed": True,
            "execution_authorized": False,
            "promotion_authorized": False,
        }
