import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from test_postgres_lineage_repository import (
    context,
    record,
    TARGET,
)

from test_postgres_lineage_validation import (
    observations,
    IDENTITY,
)

from test_postgres_prefencing_context import (
    durable_context,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.services.postgres_prefencing_trust import (
    PreFencingTrustService,
)


@pytest.fixture
def attempt_context(
    context,
    observations,
    durable_context,
):
    repository, connection, lock, path = context

    baseline = record(context, observations)

    # Isolated fixture: the incident lock follows
    # the normal-operation baseline.
    acquired = datetime.now(timezone.utc)

    connection.execute(
        """
        UPDATE recovery_execution_locks
        SET acquired_at = ?
        WHERE lock_name = 'GLOBAL_RECOVERY'
        """,
        (acquired.isoformat(),),
    )

    connection.commit()

    current = dict(observations[1])

    current["started_at"] = acquired.isoformat()
    current["checked_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    trust = PostgresTrustRepository(
        connection=connection,
        process_lock=lock,
    )

    trust.install_schema()

    service = PreFencingTrustService(
        connection=connection,
        process_lock=lock,
        max_baseline_age_seconds=300,
    )

    return {
        "connection": connection,
        "lock": lock,
        "path": path,
        "trust": trust,
        "service": service,
        "arguments": {
            "event_id": "event-test",
            "incident_id": "incident-test",
            "attempt_id": "attempt-test",
            "fencing_operation_id": "fencing-test",
            "lock_acquired_at": acquired,
            "baseline_id": baseline.baseline_id,
            **TARGET,
            "onprem": current,
        },
    }


def submit(data, **changes):
    arguments = dict(data["arguments"])
    arguments.update(changes)

    return data["service"].record_attempt(
        **arguments
    )


def count(data):
    return data["connection"].execute(
        """
        SELECT COUNT(*)
        FROM recovery_postgres_trust_evidence
        """
    ).fetchone()[0]


def snapshot(data):
    return tuple(
        data["connection"].iterdump()
    )


def test_attempt_evidence_persisted(attempt_context):
    data = attempt_context

    evidence = submit(data)

    assert type(evidence) is PostgresTrustEvidence
    assert evidence.system_identifier == IDENTITY
    assert evidence.event_id == "event-test"
    assert evidence.incident_id == "incident-test"
    assert evidence.attempt_id == "attempt-test"
    assert evidence.fencing_operation_id == (
        "fencing-test"
    )

    assert evidence.cluster_uid == TARGET["cluster_uid"]

    assert evidence.database_target_id == (
        TARGET["database_target_id"]
    )

    assert evidence.evidence_reference == (
        "isolated:postgres-lineage:"
        + data["arguments"]["baseline_id"]
    )

    assert count(data) == 1
    assert not data["connection"].in_transaction
    data["lock"].assert_owned()


def test_durable_reopen(attempt_context):
    data = attempt_context

    evidence = submit(data)

    connection = sqlite3.connect(data["path"])

    try:
        connection.execute("PRAGMA foreign_keys=ON")

        repository = PostgresTrustRepository(
            connection=connection,
            process_lock=data["lock"],
        )

        assert repository.load(
            fencing_operation_id="fencing-test"
        ) == evidence

    finally:
        connection.close()


def test_duplicate_attempt_blocked(attempt_context):
    data = attempt_context

    submit(data)

    before = snapshot(data)

    with pytest.raises(
        (PermissionError, sqlite3.IntegrityError),
    ):
        submit(
            data,
            fencing_operation_id="another-fencing",
        )

    assert snapshot(data) == before
    assert count(data) == 1


def test_duplicate_operation_blocked(
    attempt_context,
):
    data = attempt_context

    submit(data)

    before = snapshot(data)

    with pytest.raises(
        (PermissionError, sqlite3.IntegrityError),
    ):
        submit(
            data,
            attempt_id="another-attempt",
        )

    assert snapshot(data) == before
    assert count(data) == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other-event"),
        ("incident_id", "other-incident"),
        ("attempt_id", ""),
        ("fencing_operation_id", ""),
        ("baseline_id", "missing-baseline"),
        ("fencing_target_id", "wrong-aws"),
        ("cluster_uid", "wrong-cluster"),
        ("database_target_id", "wrong-database"),
    ],
)
def test_invalid_context_not_persisted(
    attempt_context, field, value,
):
    data = attempt_context
    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, **{field: value})

    assert count(data) == 0
    assert snapshot(data) == before


@pytest.mark.parametrize(
    "field,value",
    [
        ("system_identifier", "999"),
        ("in_recovery", False),
        ("transaction_read_only", False),
        ("promotion_authorized", True),
        ("replication_authorized", True),
        ("site", "aws"),
    ],
)
def test_invalid_observation_not_persisted(
    attempt_context, field, value,
):
    data = attempt_context

    current = dict(data["arguments"]["onprem"])
    current[field] = value

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(data, onprem=current)

    assert count(data) == 0
    assert snapshot(data) == before


def test_missing_observation(attempt_context):
    data = attempt_context

    with pytest.raises(PermissionError):
        submit(data, onprem=None)

    assert count(data) == 0


def test_stale_observation(attempt_context):
    data = attempt_context

    current = dict(data["arguments"]["onprem"])

    now = datetime.now(timezone.utc)

    current["started_at"] = (
        now - timedelta(seconds=40)
    ).isoformat()

    current["checked_at"] = (
        now - timedelta(seconds=39)
    ).isoformat()

    with pytest.raises(PermissionError):
        submit(data, onprem=current)

    assert count(data) == 0


def test_wrong_lock_generation(attempt_context):
    data = attempt_context

    with pytest.raises(PermissionError):
        submit(
            data,
            lock_acquired_at=(
                data["arguments"]["lock_acquired_at"]
                - timedelta(seconds=1)
            ),
        )

    assert count(data) == 0


def test_resolved_diagnosis(attempt_context):
    data = attempt_context

    data["connection"].execute(
        """
        INSERT INTO diagnosis_event_history
        VALUES (?, ?, ?)
        """,
        (
            "event-test",
            "incident-test",
            "resolved",
        ),
    )

    data["connection"].commit()

    with pytest.raises(PermissionError):
        submit(data)

    assert count(data) == 0


def test_existing_execution(attempt_context):
    data = attempt_context

    data["connection"].execute(
        """
        INSERT INTO recovery_execution_operations
        VALUES (?, ?)
        """,
        ("existing-operation", "event-test"),
    )

    data["connection"].commit()

    with pytest.raises(PermissionError):
        submit(data)

    assert count(data) == 0


def test_active_transaction(attempt_context):
    data = attempt_context
    connection = data["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match=r"^Idle connection required$",
        ):
            submit(data)

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert count(data) == 0


def test_no_recovery_authority(attempt_context):
    evidence = submit(attempt_context)

    for name in (
        "fencing_authorized",
        "promotion_authorized",
        "write_authorized",
        "lock_release_authorized",
    ):
        assert not hasattr(evidence, name)
