"""Read-only readiness assessment for administrator-managed fencing."""

from dataclasses import dataclass

from app.services.aws_manual_fencing_observer import (
    observe_manual_fencing,
)
from app.services.postgres_postfencing_validation import (
    assess_postfencing_wal,
)
from app.services.postgres_verifier import (
    observe_live_replication,
)


@dataclass(frozen=True)
class ManualFencingReadiness:
    status: str
    reason: str
    aws_checks_complete: bool = False
    historical_wal_satisfied: bool = False
    fencing_mode: str | None = None

    @property
    def promotion_authorized(self):
        return False

    @property
    def execution_authorized(self):
        return False


def assess_manual_fencing_readiness(
    *,
    baseline,
    aws_session=None,
    administrator_confirmed=False,
    historical_ec2_evidence=None,
):
    try:
        from app.services.manual_fencing_mode_binding import (
            current_fencing_mode,
        )

        mode = current_fencing_mode()

        status, reason = observe_manual_fencing(
            session=aws_session,
            **(
                {"historical_ec2_evidence": historical_ec2_evidence}
                if historical_ec2_evidence is not None else {}
            ),
        )

        if current_fencing_mode() != mode:
            return ManualFencingReadiness(
                "UNKNOWN", "FENCING_MODE_CHANGED",
            )

        if status == "FAIL":
            return ManualFencingReadiness(
                "FAIL", reason,
            )

        from app.services.manual_fencing_mode_binding import (
            fencing_checks_complete,
        )

        aws_checks_complete = fencing_checks_complete(
            status, reason,
        )

        if not aws_checks_complete:
            return ManualFencingReadiness(
                "UNKNOWN", reason,
            )

        wal_status, wal_reason = observe_manual_fencing_wal(
            baseline=baseline,
        )

        if current_fencing_mode() != mode:
            return ManualFencingReadiness(
                "UNKNOWN", "FENCING_MODE_CHANGED",
            )

        if wal_status == "FAIL":
            return ManualFencingReadiness(
                "FAIL",
                wal_reason,
                aws_checks_complete=aws_checks_complete,
            )

        wal_satisfied = (
            wal_status == "UNKNOWN"
            and wal_reason.startswith(
                "Historical WAL baseline satisfied;"
            )
        )

        return ManualFencingReadiness(
            "UNKNOWN",
            (
                "Durable fencing and recovery policy required"
                if wal_satisfied else wal_reason
            ),
            aws_checks_complete=aws_checks_complete,
            historical_wal_satisfied=wal_satisfied,
            fencing_mode=mode,
        )

    except Exception as error:
        return ManualFencingReadiness(
            "UNKNOWN",
            type(error).__name__,
        )


def observe_manual_fencing_wal(*, baseline):
    """Read current standby WAL against the persisted baseline."""
    standby = observe_live_replication(site="onprem")

    return assess_postfencing_wal(
        baseline=baseline,
        onprem=standby,
    )
