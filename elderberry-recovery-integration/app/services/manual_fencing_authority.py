"""Administrator-managed persistent fencing policy."""

from dataclasses import dataclass

from app.services.persistent_fencing_interlock import (
    manual_fencing_evidence_is_fresh,
)


@dataclass(frozen=True)
class ManualFencingAuthority:
    accepted: bool
    reason: str

    @property
    def authority(self):
        return (
            "ADMINISTRATOR_ATTESTATION"
            if self.accepted else None
        )

    @property
    def independently_verified(self):
        return False

    @property
    def execution_authorized(self):
        return False


def assess_manual_fencing_authority(
    *,
    confirmation,
    evidence,
    attestation=None,
    now=None,
):
    def deny(reason):
        return ManualFencingAuthority(False, reason)

    if type(confirmation) is not dict:
        return deny("ADMINISTRATOR_CONFIRMATION_REQUIRED")

    if (
        confirmation.get("authority")
        != "ADMINISTRATOR_ATTESTATION"
        or confirmation.get("administrator_confirmed")
        is not True
        or confirmation.get("aws_independently_verified")
        is not False
    ):
        return deny("INVALID_ADMINISTRATOR_AUTHORITY")

    if type(attestation) is not dict:
        return deny("PERSISTENT_ATTESTATION_REQUIRED")

    for field in (
        "baseline_id",
        "confirmed_at",
        "authority",
    ):
        if attestation.get(field) != confirmation.get(field):
            return deny("PERSISTENT_ATTESTATION_MISMATCH")

    for field in (
        "write_block_confirmed",
        "replacement_prevention_confirmed",
        "alternative_compute_isolated",
        "continued_fencing_confirmed",
    ):
        if attestation.get(field) is not True:
            return deny("PERSISTENT_ATTESTATION_INCOMPLETE")

    if attestation.get("independently_verified") is not False:
        return deny("INVALID_ATTESTATION_AUTHORITY")

    if type(evidence) is not dict:
        return deny("FENCING_EVIDENCE_REQUIRED")

    from app.services.manual_fencing_mode_binding import (
        current_fencing_mode,
    )

    try:
        mode = current_fencing_mode()
    except PermissionError:
        return deny("FENCING_MODE_INVALID")

    if (
        confirmation.get("fencing_mode") != mode
        or evidence.get("fencing_mode") != mode
    ):
        return deny("FENCING_OBSERVATION_MODE_MISMATCH")

    baseline = confirmation.get("baseline_id")

    if (
        type(baseline) is not str
        or not baseline.strip()
        or evidence.get("baseline_id") != baseline
    ):
        return deny("FENCING_BASELINE_MISMATCH")

    evidence_id = evidence.get("evidence_id")

    if (
        type(evidence_id) is not str
        or not evidence_id.strip()
    ):
        return deny("FENCING_EVIDENCE_ID_REQUIRED")

    if evidence.get("aws_checks_complete") is not True:
        return deny("AWS_FENCING_CHECKS_INCOMPLETE")

    if evidence.get("historical_conditions_satisfied") is not True:
        return deny("WAL_CONDITIONS_UNSATISFIED")

    if evidence.get("execution_authorized") is not False:
        return deny("INVALID_EVIDENCE_AUTHORITY")

    if evidence.get("persistent_fencing_verified") is not False:
        return deny("INVALID_INDEPENDENT_VERIFICATION_CLAIM")

    if not manual_fencing_evidence_is_fresh(
        observed_at=evidence.get("observed_at"),
        confirmed_at=confirmation.get("confirmed_at"),
        now=now,
    ):
        return deny("FENCING_EVIDENCE_STALE")

    return ManualFencingAuthority(
        True,
        "ADMINISTRATOR_FENCING_EVIDENCE_ACCEPTED",
    )


def load_bound_manual_fencing_authority(
    *,
    connection,
    process_lock,
    event_id,
    incident_id,
):
    from app.services.persistent_fencing_interlock import (
        load_administrator_confirmation,
        inspect_persistent_fencing_evidence,
    )
    from app.services.manual_fencing_attestation import (
        load_persistent_fencing_attestation,
    )

    try:
        process_lock.assert_owned()

        context = {
            "connection": connection,
            "process_lock": process_lock,
            "event_id": event_id,
            "incident_id": incident_id,
        }

        def snapshot():
            process_lock.assert_owned()

            return (
                load_administrator_confirmation(**context),
                load_persistent_fencing_attestation(**context),
                inspect_persistent_fencing_evidence(**context),
            )

        first = snapshot()

        confirmation, attestation, evidence = first

        decision = assess_manual_fencing_authority(
            confirmation=confirmation,
            attestation=attestation,
            evidence=evidence,
        )

        if decision.accepted is not True:
            return decision

        if snapshot() != first:
            return ManualFencingAuthority(
                False,
                "FENCING_CONTEXT_CHANGED",
            )

        process_lock.assert_owned()

        return assess_manual_fencing_authority(
            confirmation=confirmation,
            attestation=attestation,
            evidence=evidence,
        )

    except Exception:
        return ManualFencingAuthority(
            False,
            "BOUND_FENCING_AUTHORITY_UNAVAILABLE",
        )
