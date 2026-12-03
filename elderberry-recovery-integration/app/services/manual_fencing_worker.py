"""Manual fencing observation integration for held incidents."""

from app.db.manual_fencing_evidence_repository import (
    record_manual_fencing_observation,
)
from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)
from app.services.manual_fencing_readiness import (
    assess_manual_fencing_readiness,
)


def collect_held_fencing_evidence(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
    baseline_id,
    fencing_target_id,
    cluster_uid,
    database_target_id,
    aws_session,
    administrator_confirmed=False,
):
    process_lock.assert_owned()

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=process_lock,
    )

    baseline = repository.load(
        baseline_id=baseline_id,
        fencing_target_id=fencing_target_id,
        cluster_uid=cluster_uid,
        database_target_id=database_target_id,
    )

    if baseline is None:
        raise PermissionError("Historical lineage unavailable")

    readiness_options = {}

    if administrator_confirmed is True:
        from app.services.persistent_fencing_interlock import (
            load_administrator_confirmation,
        )

        confirmation = load_administrator_confirmation(
            connection=connection,
            process_lock=process_lock,
            event_id=event_id,
            incident_id=incident_id,
        )

        if (
            confirmation is None
            or confirmation["baseline_id"] != baseline_id
        ):
            raise PermissionError(
                "Administrator confirmation unavailable"
            )

        readiness_options["administrator_confirmed"] = True

        from app.services.manual_fencing_historical_ec2 import (
            load_historical_ec2_evidence,
        )

        historical = load_historical_ec2_evidence(
            connection=connection,
            event_id=event_id,
            incident_id=incident_id,
            baseline_id=baseline_id,
        )

        if historical is not None:
            readiness_options["historical_ec2_evidence"] = historical

    assessment = assess_manual_fencing_readiness(
        baseline=baseline,
        aws_session=aws_session,
        **readiness_options,
    )

    process_lock.assert_owned()

    evidence_id = record_manual_fencing_observation(
        connection,
        event_id=event_id,
        incident_id=incident_id,
        baseline=baseline,
        assessment=assessment,
        process_lock=process_lock,
    )

    return {
        "evidence_id": evidence_id,
        "status": assessment.status,
        "reason": assessment.reason,
        "aws_checks_complete": assessment.aws_checks_complete,
        "historical_wal_satisfied": assessment.historical_wal_satisfied,
        "promotion_authorized": False,
        "execution_authorized": False,
    }
