"""Separate manual attestation from independent fencing."""

from app.services.manual_downstream_fencing import (
    validate_downstream_manual_fencing,
)


def validate_downstream_authority(
    *,
    connection,
    process_lock,
    request,
    manual_evidence,
    lock_acquired_at,
    expected_target_id,
    independently_confirmed,
):
    if manual_evidence is None:
        if independently_confirmed is not True:
            raise PermissionError(
                "Independent fencing unconfirmed"
            )
        return None

    if independently_confirmed is not False:
        raise PermissionError(
            "Conflicting fencing authorities"
        )

    assessment = validate_downstream_manual_fencing(
        connection=connection,
        process_lock=process_lock,
        request=request,
        evidence=manual_evidence,
        lock_acquired_at=lock_acquired_at,
        expected_target_id=expected_target_id,
    )

    if (
        assessment.accepted is not True
        or assessment.independently_verified is not False
        or assessment.execution_authorized is not False
    ):
        raise PermissionError(
            "Manual fencing revalidation failed"
        )

    process_lock.assert_owned()

    return assessment
