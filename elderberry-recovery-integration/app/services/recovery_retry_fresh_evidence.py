from datetime import datetime, timezone

from app.services.manual_fencing_readiness import (
    assess_manual_fencing_readiness,
)


def collect_retry_fresh_evidence(
    *,
    connection,
    process_lock,
    approval,
    baseline,
    aws_session=None,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError(
            "Fresh evidence requires an idle connection"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    approval.require_fresh(now=datetime.now(timezone.utc))

    def require_context():
        row = connection.execute(
            """
            SELECT e.status, e.incident_status, l.acquired_at
            FROM main.recovery_events e
            JOIN main.recovery_execution_locks l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
              AND e.failure_type = 'SITE_OUTAGE'
            """,
            (
                approval.event_id,
                approval.incident_id,
            ),
        ).fetchall()

        if row != [
            (
                "HOLD",
                "OPEN",
                approval.previous_lock_acquired_at,
            )
        ]:
            raise PermissionError(
                "Retry recovery context changed"
            )

    require_context()

    started_at = datetime.now(timezone.utc)

    from app.services.manual_fencing_historical_ec2 import (
        load_historical_ec2_evidence,
    )

    historical = load_historical_ec2_evidence(
        connection=connection,
        event_id=approval.event_id,
        incident_id=approval.incident_id,
        baseline_id=baseline.baseline_id,
    )

    readiness_options = {}

    if historical is not None:
        readiness_options["historical_ec2_evidence"] = historical

    assessment = assess_manual_fencing_readiness(
        baseline=baseline,
        aws_session=aws_session,
        administrator_confirmed=False,
        **readiness_options,
    )

    completed_at = datetime.now(timezone.utc)

    elapsed = (
        completed_at - started_at
    ).total_seconds()

    if not 0 <= elapsed <= 30:
        raise PermissionError(
            "Fresh evidence collection expired"
        )

    process_lock.assert_owned()
    require_context()
    approval.require_fresh(now=completed_at)

    if assessment.status != "UNKNOWN":
        raise PermissionError(
            "Unexpected manual fencing assessment"
        )

    if assessment.fencing_mode != "AWS_COMPUTE":
        raise PermissionError(
            "Unsupported retry fencing mode"
        )

    if assessment.aws_checks_complete is not True:
        raise PermissionError(
            "AWS fencing checks incomplete"
        )

    if assessment.historical_wal_satisfied is not True:
        raise PermissionError(
            "Historical WAL evidence incomplete"
        )

    return {
        "assessment": assessment,
        "started_at": started_at,
        "completed_at": completed_at,
        "retry_authorized": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
