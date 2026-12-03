from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.cnpg_promotion import CNPGPromotionRequest

from app.services.recovery_predecessor_evidence import (
    PredecessorEvidenceError,
    validate_manual_fencing_predecessor,
)

from app.services.manual_fencing_predecessor import (
    load_manual_fencing_predecessor,
)

from test_manual_fencing_journal import payload
from test_manual_fencing_journal_repository import context


@pytest.fixture
def successor_context(context):
    connection, repository, evidence, lock = context

    operation = evidence.operation

    request = CNPGPromotionRequest(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        operation_id=str(uuid4()),
        fencing_operation_id=operation.operation_id,
        requested_at=datetime.now(timezone.utc),
        kubernetes_cluster_id="synthetic-onprem",
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid=str(uuid4()),
    )

    return {
        "connection": connection,
        "repository": repository,
        "evidence": evidence,
        "lock": lock,
        "request": request,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
    }


def validate(data):
    return validate_manual_fencing_predecessor(
        request=data["request"],
        attempt_id=data["attempt_id"],
        lock_acquired_at=data["lock_acquired_at"],
        evidence=data["evidence"],
    )


def load(data):
    return load_manual_fencing_predecessor(
        connection=data["connection"],
        process_lock=data["lock"],
        request=data["request"],
        attempt_id=data["attempt_id"],
        lock_acquired_at=data["lock_acquired_at"],
    )


def store(data):
    connection = data["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        data["repository"]._record_in_transaction(
            evidence=data["evidence"]
        )

        connection.commit()

    except BaseException:
        connection.rollback()
        raise


def test_manual_predecessor_metadata(successor_context):
    data = successor_context

    result = validate(data)

    assert result == data["evidence"]
    assert result.authority == "ADMINISTRATOR_ATTESTATION"
    assert result.independently_verified is False
    assert result.execution_authorized is False
    assert result.promotion_authorized is False


def test_durable_manual_predecessor(successor_context):
    data = successor_context

    store(data)

    before = tuple(data["connection"].iterdump())

    result = load(data)

    assert result == data["evidence"]

    assert tuple(
        data["connection"].iterdump()
    ) == before

    assert not data["connection"].in_transaction


@pytest.mark.parametrize("field", [
    "event_id",
    "incident_id",
    "fencing_operation_id",
])
def test_request_identity_mismatch(
    successor_context,
    field,
):
    data = successor_context

    data["request"] = data["request"].model_copy(
        update={field: str(uuid4())}
    )

    with pytest.raises(PredecessorEvidenceError):
        validate(data)


def test_attempt_mismatch(successor_context):
    data = successor_context

    data["attempt_id"] = str(uuid4())

    with pytest.raises(PredecessorEvidenceError):
        validate(data)


def test_lock_generation_mismatch(successor_context):
    data = successor_context

    data["lock_acquired_at"] -= timedelta(seconds=1)

    with pytest.raises(PredecessorEvidenceError):
        validate(data)


def test_invalid_chronology(successor_context):
    data = successor_context

    data["request"] = data["request"].model_copy(
        update={
            "requested_at":
                data["evidence"].recorded_at
                - timedelta(seconds=1)
        }
    )

    with pytest.raises(PredecessorEvidenceError):
        validate(data)


def test_missing_durable_predecessor(successor_context):
    with pytest.raises(RuntimeError):
        load(successor_context)


def test_closed_incident_rejected(successor_context):
    data = successor_context

    store(data)

    connection = data["connection"]

    connection.execute("""
        UPDATE recovery_events
        SET incident_status = 'CLOSED'
    """)

    connection.commit()

    with pytest.raises(RuntimeError):
        load(data)


def test_lost_lock_rejected(successor_context):
    data = successor_context

    store(data)

    data["lock"].assert_owned.side_effect = RuntimeError(
        "Lock lost"
    )

    with pytest.raises(RuntimeError, match="Lock lost"):
        load(data)
