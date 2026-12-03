from datetime import datetime, timedelta, timezone

import pytest

from app.models.trusted_safety import (
    TrustedSafetyEvidence,
    SafetyCheckEvidence,
    SafetyCheckStatus,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.manual_recovery_reentry import (
    prepare_manual_recovery_reentry,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context
from test_atomic_manual_fencing_record import atomic_context

from test_atomic_manual_recovery_reentry import (
    reentry_context,
    dump,
    assert_integrity,
)

from test_durable_stage_evidence_atomicity import (
    successor_cnpg_fields,
)


@pytest.fixture
def service_context(reentry_context):
    c = reentry_context

    operation = c["intent"].operation
    evidence = c["evidence"]

    now = datetime.now(timezone.utc)

    check = SafetyCheckEvidence(
        status=SafetyCheckStatus.PASS,
        provider="isolated-test-provider",
        checked_at=now,
        reason="Synthetic readiness observation",
    )

    fencing_check = check.model_copy(
        update={"status": SafetyCheckStatus.UNKNOWN}
    )

    safety = TrustedSafetyEvidence(
        incident_id=operation.incident_id,
        recovery_site=check,
        primary_fencing=fencing_check,
        replication=check,
        standby_readiness=check,
        collected_at=now,
    )

    target = successor_cnpg_fields()

    values = {
        "connection": c["connection"],
        "process_lock": c["lock"],
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "lock_acquired_at": operation.lock_acquired_at,
        "manual_fencing_target": {
            "fencing_target_id": c["request"].target_id,
            "cluster_uid": target["cluster_uid"],
            "database_target_id": "test-database",
        },
        "cnpg_target": target,
        "safety_observation": safety,
        "safety_started_at": now - timedelta(seconds=1),
        "manual_observation": {
            "evidence_id": evidence.evidence_id,
            "status": "UNKNOWN",
            "aws_checks_complete": True,
            "historical_wal_satisfied": True,
            "execution_authorized": False,
            "promotion_authorized": False,
        },
    }

    def invoke(**overrides):
        arguments = dict(values)
        arguments.update(overrides)

        return prepare_manual_recovery_reentry(
            **arguments
        )

    return {
        **c,
        "invoke": invoke,
        "service_values": values,
    }


def test_service_atomic_commit(service_context):
    c = service_context
    db = c["connection"]

    manual, successor = c["invoke"]()

    assert manual.status is JournalStatus.MANUAL_ATTESTED

    assert successor.status is (
        JournalStatus.INTENT_RECORDED
    )

    assert manual.operation.attempt_id == (
        successor.operation.attempt_id
    )

    assert successor.operation.predecessor_operation_ids == (
        manual.operation.operation_id,
    )

    assert successor.operation.requested_at >= (
        manual.recorded_at
    )

    assert db.execute("""
        SELECT status FROM recovery_events
    """).fetchone()[0] == "RECOVERING"

    assert not successor.execution_authorized
    assert not successor.lock_release_allowed

    assert_integrity(db)


@pytest.mark.parametrize("flag", [
    "ELDERBERRY_AUTO_RECOVERY_ENABLED",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED",
])
def test_disabled(service_context, monkeypatch, flag):
    c = service_context
    db = c["connection"]

    before = dump(db)

    monkeypatch.setenv(flag, "false")

    with pytest.raises(
        PermissionError,
        match="AUTOMATIC_EXECUTION_DISABLED",
    ):
        c["invoke"]()

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("field", [
    "recovery_site",
    "replication",
    "standby_readiness",
])
@pytest.mark.parametrize("status", [
    SafetyCheckStatus.FAIL,
    SafetyCheckStatus.UNKNOWN,
])
def test_manual_readiness_policy(
    service_context,
    field,
    status,
):
    if (
        field == "replication"
        and status is SafetyCheckStatus.UNKNOWN
    ):
        c = service_context
        safety = c["service_values"]["safety_observation"]

        observed = safety.model_copy(
            update={
                "replication": safety.replication.model_copy(
                    update={"status": status}
                )
            }
        )

        manual_entry, successor_entry = c["invoke"](
            safety_observation=observed
        )

        assert manual_entry.status.value == "MANUAL_ATTESTED"
        assert successor_entry.status.value == "INTENT_RECORDED"
        assert successor_entry.operation.stage.value == "CNPG_PROMOTION"

        assert_integrity(c["connection"])
        return

    c = service_context
    db = c["connection"]

    before = dump(db)

    safety = c["service_values"]["safety_observation"]

    invalid = safety.model_copy(
        update={
            field: getattr(safety, field).model_copy(
                update={"status": status}
            )
        }
    )

    with pytest.raises(
        PermissionError,
        match="RECOVERY_READINESS_UNSATISFIED",
    ):
        c["invoke"](safety_observation=invalid)

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("field,value", [
    ("status", "FAIL"),
    ("aws_checks_complete", False),
    ("historical_wal_satisfied", False),
    ("execution_authorized", True),
    ("promotion_authorized", True),
])
def test_manual_observation_rejected(
    service_context,
    field,
    value,
):
    c = service_context
    db = c["connection"]

    before = dump(db)

    observation = dict(
        c["service_values"]["manual_observation"]
    )

    observation[field] = value

    with pytest.raises(
        PermissionError,
        match="MANUAL_OBSERVATION_UNSATISFIED",
    ):
        c["invoke"](manual_observation=observation)

    assert dump(db) == before
    assert_integrity(db)


def test_incident_mismatch(service_context):
    c = service_context
    db = c["connection"]

    before = dump(db)

    safety = c["service_values"]["safety_observation"]

    invalid = safety.model_copy(
        update={"incident_id": "different-incident"}
    )

    with pytest.raises(
        PermissionError,
        match="SAFETY_INCIDENT_MISMATCH",
    ):
        c["invoke"](safety_observation=invalid)

    assert dump(db) == before


def test_cnpg_uid_mismatch(service_context):
    c = service_context
    db = c["connection"]

    before = dump(db)

    target = dict(c["service_values"]["cnpg_target"])
    target["cluster_uid"] = "different-cluster"

    with pytest.raises(
        PermissionError,
        match="CNPG_CLUSTER_UID_MISMATCH",
    ):
        c["invoke"](cnpg_target=target)

    assert dump(db) == before


@pytest.mark.parametrize("offset", [-31, 60])
def test_invalid_observation_time(
    service_context,
    offset,
):
    c = service_context
    db = c["connection"]

    before = dump(db)

    safety = c["service_values"]["safety_observation"]

    timestamp = (
        datetime.now(timezone.utc)
        + timedelta(seconds=offset)
    )

    invalid = safety.model_copy(
        update={"collected_at": timestamp}
    )

    with pytest.raises(
        PermissionError,
        match="RECOVERY_READINESS_STALE",
    ):
        c["invoke"](safety_observation=invalid)

    assert dump(db) == before


def test_changed_evidence_identity(service_context):
    c = service_context
    db = c["connection"]

    before = dump(db)

    observation = dict(
        c["service_values"]["manual_observation"]
    )

    observation["evidence_id"] = "different-evidence"

    with pytest.raises(
        PermissionError,
        match="MANUAL_OBSERVATION_CHANGED",
    ):
        c["invoke"](manual_observation=observation)

    assert dump(db) == before
    assert_integrity(db)


@pytest.mark.parametrize("field,value", [
    ("historical_wal_satisfied", False),
    ("aws_checks_complete", False),
    ("historical_wal_satisfied", None),
    ("historical_wal_satisfied", 1),
    ("execution_authorized", True),
    ("promotion_authorized", True),
    ("status", "FAIL"),
])
def test_unknown_replication_requires_manual_evidence(
    service_context,
    field,
    value,
):
    c = service_context
    db = c["connection"]
    before = dump(db)

    safety = c["service_values"]["safety_observation"]

    observed = safety.model_copy(
        update={
            "replication": safety.replication.model_copy(
                update={"status": SafetyCheckStatus.UNKNOWN}
            )
        }
    )

    manual = dict(
        c["service_values"]["manual_observation"]
    )
    manual[field] = value

    with pytest.raises(
        PermissionError,
        match="MANUAL_OBSERVATION_UNSATISFIED",
    ):
        c["invoke"](
            safety_observation=observed,
            manual_observation=manual,
        )

    assert dump(db) == before
    assert_integrity(db)


def test_unknown_replication_rejects_stale_observation(
    service_context,
):
    c = service_context
    db = c["connection"]
    before = dump(db)

    safety = c["service_values"]["safety_observation"]

    observed = safety.model_copy(
        update={
            "replication": safety.replication.model_copy(
                update={
                    "status": SafetyCheckStatus.UNKNOWN,
                    "checked_at": (
                        datetime.now(timezone.utc)
                        - timedelta(seconds=60)
                    ),
                }
            )
        }
    )

    with pytest.raises(
        PermissionError,
        match="RECOVERY_READINESS_STALE",
    ):
        c["invoke"](safety_observation=observed)

    assert dump(db) == before
    assert_integrity(db)
