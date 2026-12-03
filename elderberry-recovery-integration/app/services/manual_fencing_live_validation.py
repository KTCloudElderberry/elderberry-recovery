"""Read-only live validation of administrator fencing."""

from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic

from app.services.aws_manual_fencing_observer import (
    observe_manual_fencing,
)

from app.services.manual_fencing_predecessor import (
    load_manual_fencing_predecessor,
)


@dataclass(frozen=True)
class ManualFencingLiveAssessment:
    accepted: bool
    reason: str
    checked_at: datetime

    @property
    def independently_verified(self):
        return False

    @property
    def execution_authorized(self):
        return False


def assess_live_manual_fencing(
    *,
    connection,
    process_lock,
    request,
    attempt_id,
    lock_acquired_at,
    aws_session=None,
):
    def result(accepted, reason):
        return ManualFencingLiveAssessment(
            accepted=accepted,
            reason=reason,
            checked_at=datetime.now(timezone.utc),
        )

    try:
        started = datetime.now(timezone.utc)
        started_monotonic = monotonic()

        process_lock.assert_owned()

        context = {
            "connection": connection,
            "process_lock": process_lock,
            "request": request,
            "attempt_id": attempt_id,
            "lock_acquired_at": lock_acquired_at,
        }

        before = load_manual_fencing_predecessor(
            **context
        )

        if (
            before.authority != "ADMINISTRATOR_ATTESTATION"
            or before.independently_verified is not False
            or before.write_block_confirmed is not True
            or before.replacement_prevention_confirmed is not True
            or before.alternative_compute_isolated is not True
            or before.continued_fencing_confirmed is not True
            or before.aws_checks_complete is not True
            or before.historical_wal_satisfied is not True
        ):
            return result(
                False,
                "MANUAL_FENCING_AUTHORITY_INVALID",
            )

        from app.services.manual_fencing_mode_binding import (
            require_fencing_mode,
            fencing_checks_complete,
        )

        mode_context = {
            "connection": connection,
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "lock_acquired_at": (
                before.operation.lock_acquired_at.isoformat()
            ),
            "baseline_id": before.baseline_id,
        }

        require_fencing_mode(**mode_context)

        status, reason = observe_manual_fencing(
            session=aws_session,
        )

        if (
            status == "UNKNOWN"
            and type(reason) is str
            and reason.startswith(
                "Original EC2 historical termination evidence required;"
            )
        ):
            from app.services.manual_fencing_historical_ec2 import (
                load_historical_ec2_evidence,
            )

            historical = load_historical_ec2_evidence(
                connection=connection,
                event_id=request.event_id,
                incident_id=request.incident_id,
                baseline_id=before.baseline_id,
            )

            if historical is not None:
                process_lock.assert_owned()
                require_fencing_mode(**mode_context)

                status, reason = observe_manual_fencing(
                    session=aws_session,
                    historical_ec2_evidence=historical,
                )

        if not fencing_checks_complete(status, reason):
            return result(
                False,
                "LIVE_AWS_FENCING_UNCONFIRMED",
            )

        process_lock.assert_owned()

        after = load_manual_fencing_predecessor(
            **context
        )

        if after != before:
            return result(
                False,
                "MANUAL_FENCING_CONTEXT_CHANGED",
            )

        current = datetime.now(timezone.utc)

        if (
            not 0 <= monotonic() - started_monotonic <= 30
            or not 0 <= (current - started).total_seconds() <= 30
        ):
            return result(
                False,
                "LIVE_FENCING_EVIDENCE_EXPIRED",
            )

        process_lock.assert_owned()

        require_fencing_mode(**mode_context)

        return result(
            True,
            "ADMINISTRATOR_FENCING_AND_AWS_CHECKS_ACCEPTED",
        )

    except Exception:
        return result(
            False,
            "LIVE_MANUAL_FENCING_VALIDATION_FAILED",
        )
