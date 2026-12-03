"""Read-only pre-execution safety revalidation.

A passing result is a safety assessment only.
It never authorizes infrastructure mutations.
"""

from contextlib import closing
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from app.core.auto_safety_gate import (
    MAX_EVIDENCE_AGE,
    AutoSafetyStatus,
    assess_auto_safety,
)
from app.core.incident_guard import LOCK_NAME
from app.db.database import get_connection
from app.models.events import FailureType
from app.models.recovery import RecoveryStatus
from app.models.trusted_safety import (
    SafetyCheckStatus,
    TrustedSafetyEvidence,
)
from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)


class RevalidationPhase(str, Enum):
    BEFORE_FENCING = "BEFORE_FENCING"
    BEFORE_PROMOTION = "BEFORE_PROMOTION"


class RevalidationStatus(str, Enum):
    PASSED = "PASSED"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class RevalidationResult:
    status: RevalidationStatus
    event_id: str
    phase: RevalidationPhase
    reason: str


def _read_context_on_connection(
    connection: sqlite3.Connection,
    event_id: str,
) -> dict | None:
    """Read recovery context without taking connection ownership."""

    if not isinstance(connection, sqlite3.Connection):
        raise TypeError("SQLite connection is required")

    if connection.in_transaction:
        raise RuntimeError(
            "An idle dedicated connection is required"
        )

    foreign_keys = connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()

    if foreign_keys is None or foreign_keys[0] != 1:
        raise RuntimeError(
            "Foreign key enforcement is required"
        )

    temporary = connection.execute(
        """
        SELECT name
        FROM temp.sqlite_master
        WHERE type IN ('table', 'view', 'trigger')
        LIMIT 1
        """
    ).fetchone()

    if temporary is not None:
        raise RuntimeError(
            "Temporary schema objects are not allowed"
        )

    cursor = connection.execute(
        """
        SELECT
            e.event_id,
            e.incident_id,
            e.failure_type,
            e.status,
            e.incident_status,
            l.event_id AS lock_owner,
            l.acquired_at AS lock_acquired_at
        FROM main.recovery_events AS e
        LEFT JOIN main.recovery_execution_locks AS l
            ON l.lock_name = ?
        WHERE e.event_id = ?
        LIMIT 2
        """,
        (LOCK_NAME, event_id),
    )

    try:
        columns = tuple(
            item[0]
            for item in cursor.description
        )

        rows = cursor.fetchall()

        if len(rows) > 1:
            raise RuntimeError(
                "Ambiguous recovery context"
            )

        if not rows:
            return None

        return dict(zip(columns, rows[0]))

    finally:
        cursor.close()


def _read_execution_context(
    event_id: str,
    *,
    connection: sqlite3.Connection | None = None,
) -> dict | None:
    """Read event and global lock in one SQL snapshot.

    A supplied connection remains owned by the caller.
    Legacy callers retain the dedicated read-only connection.
    """

    if connection is not None:
        return _read_context_on_connection(
            connection,
            event_id,
        )

    with closing(get_connection()) as owned_connection:
        owned_connection.execute(
            "PRAGMA query_only = ON"
        )

        return _read_context_on_connection(
            owned_connection,
            event_id,
        )


def _context_error(
    context: dict | None,
    event_id: str,
    incident_id: str,
    phase: RevalidationPhase,
) -> str | None:
    if context is None:
        return "Recovery event not found"

    if context["incident_id"] != incident_id:
        return "Incident identifier mismatch"

    if context["incident_status"] != "OPEN":
        return "Incident is not open"

    if context["failure_type"] != FailureType.SITE_OUTAGE.value:
        return "Unsupported failure type"

    expected_status = (
        RecoveryStatus.VALIDATING.value
        if phase == RevalidationPhase.BEFORE_FENCING
        else RecoveryStatus.RECOVERING.value
    )

    if context["status"] != expected_status:
        return "Unexpected recovery state for phase"

    if context["lock_owner"] != event_id:
        return "Recovery does not own the global lock"

    if not context["lock_acquired_at"]:
        return "Lock acquisition timestamp is missing"

    return None


def _aware(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _freshness_error(
    evidence: TrustedSafetyEvidence,
    collection_started_at: datetime,
    current: datetime,
) -> str | None:
    if not _aware(current):
        return "Current time lacks timezone"

    if current < collection_started_at:
        return "Clock moved backwards during revalidation"

    if current - collection_started_at > MAX_EVIDENCE_AGE:
        return "Revalidation exceeded evidence age limit"

    checks = (
        evidence.recovery_site,
        evidence.primary_fencing,
        evidence.replication,
        evidence.standby_readiness,
    )

    timestamps = [evidence.collected_at]
    timestamps.extend(
        check.checked_at for check in checks
    )

    for timestamp in timestamps:
        if not _aware(timestamp):
            return "Evidence timestamp lacks timezone"

        if timestamp > current:
            return "Evidence timestamp is in the future"

        if timestamp < collection_started_at:
            return "Evidence predates current revalidation"

        if current - timestamp > MAX_EVIDENCE_AGE:
            return "Infrastructure evidence is stale"

    for check in checks:
        if check.checked_at > evidence.collected_at:
            return "Check timestamp exceeds collection timestamp"

    return None


def revalidate_before_execution(
    *,
    event_id: str,
    incident_id: str,
    phase: RevalidationPhase,
    provider: TrustedInfrastructureProvider | None,
    connection: sqlite3.Connection | None = None,
    expected_lock_acquired_at: datetime | None = None,
    manual_fencing_evidence=None,
    manual_request=None,
    process_lock=None,
) -> RevalidationResult:
    """Recollect safety evidence and verify reservation context.

    This function does not change recovery state, release locks,
    or grant execution authority.
    """

    for identifier in (event_id, incident_id):
        if (
            not isinstance(identifier, str)
            or not identifier.strip()
            or len(identifier) > 128
        ):
            raise ValueError("Invalid recovery identifier")

    if not isinstance(phase, RevalidationPhase):
        raise ValueError("Invalid revalidation phase")

    def blocked(reason: str) -> RevalidationResult:
        return RevalidationResult(
            status=RevalidationStatus.BLOCKED,
            event_id=event_id,
            phase=phase,
            reason=reason,
        )

    if (
        (connection is None)
        != (expected_lock_acquired_at is None)
    ):
        return blocked(
            "Shared connection and expected lock generation "
            "must be supplied together"
        )

    if expected_lock_acquired_at is not None:
        if (
            not isinstance(expected_lock_acquired_at, datetime)
            or not _aware(expected_lock_acquired_at)
            or expected_lock_acquired_at > datetime.now(timezone.utc)
        ):
            return blocked(
                "Invalid expected lock generation"
            )

    if not isinstance(
        provider,
        TrustedInfrastructureProvider,
    ):
        return blocked(
            "Internal infrastructure provider is unavailable"
        )

    try:
        initial_context = (
            _read_execution_context(event_id)
            if connection is None
            else _read_execution_context(
                event_id,
                connection=connection,
            )
        )

        error = _context_error(
            initial_context,
            event_id,
            incident_id,
            phase,
        )

        if error:
            return blocked(error)

        lock_time = datetime.fromisoformat(
            initial_context["lock_acquired_at"]
        )

        collection_started_at = datetime.now(timezone.utc)

        if not _aware(lock_time):
            return blocked(
                "Lock acquisition timestamp lacks timezone"
            )

        if lock_time > collection_started_at:
            return blocked(
                "Lock acquisition timestamp is in the future"
            )

        if (
            expected_lock_acquired_at is not None
            and lock_time != expected_lock_acquired_at
        ):
            return blocked(
                "Recovery lock generation does not match"
            )

        if manual_fencing_evidence is not None:
            from app.services.manual_fencing_stage_safety import (
                validate_manual_stage_safety,
            )

            from app.services.recovery_execution_journal import (
                CNPGPromotionRequest,
            )

            if (
                phase is not RevalidationPhase.BEFORE_PROMOTION
                or connection is None
                or expected_lock_acquired_at is None
                or process_lock is None
                or type(manual_request) is not CNPGPromotionRequest
                or manual_request.event_id != event_id
                or manual_request.incident_id != incident_id
                or manual_fencing_evidence.operation.lock_acquired_at
                    != expected_lock_acquired_at
            ):
                return blocked(
                    "Invalid manual promotion context"
                )

            manual_assessment = validate_manual_stage_safety(
                connection=connection,
                process_lock=process_lock,
                request=manual_request,
                evidence=manual_fencing_evidence,
            )

            if (
                manual_assessment.accepted is not True
                or manual_assessment.independently_verified
                    is not False
                or manual_assessment.execution_authorized
                    is not False
            ):
                return blocked(
                    "Manual fencing revalidation failed"
                )

        elif (
            manual_request is not None
            or process_lock is not None
        ):
            return blocked(
                "Incomplete manual fencing context"
            )

        if manual_fencing_evidence is not None:
            from app.db.postgres_lineage_repository import (
                PostgresLineageRepository,
            )

            from app.services.manual_fencing_readiness import (
                observe_manual_fencing_wal,
            )

            from app.db.recovery_execution_journal_repository import (
                RecoveryExecutionJournalRepository,
            )

            from app.services.recovery_execution_journal import (
                restore_journal_request,
            )

            process_lock.assert_owned()

            operation = manual_fencing_evidence.operation

            journal = RecoveryExecutionJournalRepository(
                connection=connection,
            )

            stored_operation, stored_json = (
                journal.load_durable_request(
                    operation_id=operation.operation_id,
                )
            )

            if stored_operation != operation:
                return blocked(
                    "WAL fencing operation mismatch"
                )

            fencing_request = restore_journal_request(
                operation=stored_operation,
                request_json=stored_json,
            )

            rows = connection.execute(
                """
                SELECT fencing_target_id,
                       cluster_uid,
                       database_target_id
                FROM main.recovery_postgres_lineage_baselines
                WHERE baseline_id = ?
                """,
                (manual_fencing_evidence.baseline_id,),
            ).fetchall()

            if len(rows) != 1:
                return blocked(
                    "Historical WAL baseline unavailable"
                )

            target_id, cluster_uid, database_target_id = rows[0]

            if (
                target_id != fencing_request.target_id
                or cluster_uid != manual_request.cluster_uid
                or type(database_target_id) is not str
                or not database_target_id.strip()
            ):
                return blocked(
                    "Historical WAL target mismatch"
                )

            lineage = PostgresLineageRepository(
                connection=connection,
                process_lock=process_lock,
            )

            baseline_options = {
                "baseline_id":
                    manual_fencing_evidence.baseline_id,
                "fencing_target_id": target_id,
                "cluster_uid": cluster_uid,
                "database_target_id": database_target_id,
            }

            baseline = lineage.load(**baseline_options)

            wal_started_at = datetime.now(timezone.utc)

            wal_status, wal_reason = (
                observe_manual_fencing_wal(
                    baseline=baseline,
                )
            )

            if (
                wal_status != "UNKNOWN"
                or type(wal_reason) is not str
                or not wal_reason.startswith(
                    "Historical WAL baseline satisfied;"
                )
            ):
                return blocked(
                    "Live standby WAL validation failed"
                )

            if lineage.load(**baseline_options) != baseline:
                return blocked(
                    "Historical WAL baseline changed"
                )

            process_lock.assert_owned()

        evidence = provider.collect(incident_id)

        if not isinstance(
            evidence,
            TrustedSafetyEvidence,
        ):
            return blocked(
                "Invalid infrastructure evidence"
            )

        evidence = TrustedSafetyEvidence.model_validate(
            evidence.model_dump()
        )

        if evidence.incident_id != incident_id:
            return blocked(
                "Evidence incident does not match"
            )

        latest_context = (
            _read_execution_context(event_id)
            if connection is None
            else _read_execution_context(
                event_id,
                connection=connection,
            )
        )

        error = _context_error(
            latest_context,
            event_id,
            incident_id,
            phase,
        )

        if error:
            return blocked(error)

        if expected_lock_acquired_at is not None:
            latest_lock_time = datetime.fromisoformat(
                latest_context["lock_acquired_at"]
            )

            if (
                not _aware(latest_lock_time)
                or latest_lock_time != expected_lock_acquired_at
            ):
                return blocked(
                    "Recovery lock generation changed"
                )

        if latest_context != initial_context:
            return blocked(
                "Recovery context changed during revalidation"
            )

        current = datetime.now(timezone.utc)

        error = _freshness_error(
            evidence,
            collection_started_at,
            current,
        )

        if error:
            return blocked(error)

        if (
            phase == RevalidationPhase.BEFORE_FENCING
            or manual_fencing_evidence is not None
        ):
            checks = {
                "recovery_site": evidence.recovery_site,
                "replication": evidence.replication,
                "standby_readiness": evidence.standby_readiness,
            }

            if manual_fencing_evidence is not None:
                # Manual fencing disconnects the old WAL sender.
                # Fresh historical WAL validation above is required.
                # Never reinterpret streaming evidence as PASS.
                if evidence.replication.status not in (
                    SafetyCheckStatus.PASS,
                    SafetyCheckStatus.UNKNOWN,
                ):
                    return blocked(
                        "Explicit replication failure"
                    )

                del checks["replication"]

            for name, check in checks.items():
                if check.status != SafetyCheckStatus.PASS:
                    return blocked(
                        f"{name} check is not PASS"
                    )

            if manual_fencing_evidence is not None:
                if evidence.primary_fencing.status not in (
                    SafetyCheckStatus.PASS,
                    SafetyCheckStatus.UNKNOWN,
                ):
                    return blocked(
                        "Primary fencing check rejected"
                    )

                if not (
                    0 <= (
                        current - manual_assessment.checked_at
                    ).total_seconds() <= 30
                ):
                    return blocked(
                        "Manual fencing evidence expired"
                    )

                if not (
                    0 <= (
                        current - wal_started_at
                    ).total_seconds() <= 30
                ):
                    return blocked(
                        "Live standby WAL evidence expired"
                    )

                process_lock.assert_owned()

        else:
            assessment = assess_auto_safety(
                incident_id=incident_id,
                failure_type=FailureType.SITE_OUTAGE,
                incident_open=True,
                evidence=evidence,
                now=current,
            )

            if assessment.status != AutoSafetyStatus.ELIGIBLE:
                return blocked(assessment.reason)

        return RevalidationResult(
            status=RevalidationStatus.PASSED,
            event_id=event_id,
            phase=phase,
            reason=(
                "Phase safety metadata checks passed; "
                "execution authority is not granted"
            ),
        )

    except Exception:
        return blocked(
            "Pre-execution safety revalidation failed"
        )
