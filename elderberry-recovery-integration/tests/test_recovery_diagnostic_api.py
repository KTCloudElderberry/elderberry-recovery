from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import sqlite3
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.db.database as database

from app.api.recovery import router

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.models.primary_fencing import FencingRequest

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)

from app.services.recovery_execution_journal import (
    build_journal_operation,
)


ADMIN_KEY = "synthetic-diagnostic-test-admin-key"


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    path = tmp_path / "diagnostic_test.db"

    monkeypatch.setattr(database, "DB_PATH", path)

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY
    )
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true"
    )

    for key in (
        "ELDERBERRY_READINESS_ENABLED",
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "ELDERBERRY_NOTIFICATION_WORKER_ENABLED",
    ):
        monkeypatch.setenv(key, "false")

    database.init_db()

    assert database.DB_PATH == path
    assert path.parent == tmp_path

    return path


@pytest.fixture
def client(isolated_db):
    app = FastAPI()
    app.include_router(router)

    with TestClient(
        app,
        headers={"X-Admin-API-Key": ADMIN_KEY},
    ) as test_client:
        yield test_client


def snapshot(path):
    with closing(
        sqlite3.connect(
            path.as_uri() + "?mode=ro",
            uri=True,
        )
    ) as connection:
        connection.execute("PRAGMA query_only=ON")

        dump = "\n".join(connection.iterdump())

    return sha256(dump.encode()).hexdigest()


def create_event(client):
    event_id = str(uuid4())

    response = client.post(
        "/api/v1/recovery/evaluate",
        json={
            "event": {
                "event_id": event_id,
                "failure_type": "SITE_OUTAGE",
                "source": "pytest-diagnostic",
                "detected_at": datetime.now(
                    timezone.utc
                ).isoformat(),
                "description": "Synthetic diagnostic test",
            },
            "context": {
                "recovery_site_available": True,
                "primary_fenced": True,
                "replication_healthy": True,
            },
            "mode": "AUTO",
        },
    )

    assert response.status_code == 200, response.text

    return event_id


def create_journal(
    path,
    client,
    *,
    final_status,
    outcome=None,
):
    event_id = create_event(client)

    now = datetime.now(timezone.utc)
    lock_time = now - timedelta(seconds=10)

    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA foreign_keys=ON")

        incident = connection.execute(
            """
            SELECT incident_id
            FROM recovery_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()

        assert incident is not None

        # The evaluate API does not necessarily assign
        # an incident ID. Establish synthetic incident
        # identity only in the isolated test database.
        incident_id = incident[0] or str(uuid4())

        # Synthetic active recovery context.
        # This affects only the temporary test database.
        connection.execute(
            """
            UPDATE recovery_events
            SET status = 'VALIDATING',
                incident_status = 'OPEN',
                incident_id = ?
            WHERE event_id = ?
            """,
            (incident_id, event_id),
        )

        connection.execute(
            """
            INSERT INTO recovery_execution_locks (
                lock_name,
                event_id,
                acquired_at
            )
            VALUES (?, ?, ?)
            """,
            (
                "GLOBAL_RECOVERY",
                event_id,
                lock_time.isoformat(),
            ),
        )

        connection.commit()

        request = FencingRequest(
            event_id=event_id,
            incident_id=incident_id,
            operation_id=str(uuid4()),
            target_id="synthetic-nodegroup",
            requested_at=now-timedelta(seconds=5),
        )

        operation = build_journal_operation(
            request=request,
            attempt_id=str(uuid4()),
            lock_acquired_at=lock_time,
        )

        repository = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        intent = JournalEntry(
            operation=operation,
            status=JournalStatus.INTENT_RECORDED,
            revision=0,
            recorded_at=now-timedelta(seconds=4),
            reason="Synthetic intent",
        )

        repository.record_intent(intent)

        dispatch = JournalEntry(
            operation=operation,
            status=JournalStatus.DISPATCHING,
            revision=1,
            recorded_at=now-timedelta(seconds=3),
            reason="Synthetic dispatch",
        )

        repository.append_entry(
            dispatch,
            expected_revision=intent.revision,
        )

        fields = {
            "operation": operation,
            "status": final_status,
            "revision": 2,
            "recorded_at": now,
            "reason": "Synthetic diagnostic outcome",
        }

        if outcome is not None:
            fields.update(
                outcome=outcome,
                executor="aws:eks-fencing",
                execution_completed_at=(
                    now-timedelta(seconds=1)
                ),
                execution_evidence_reference=(
                    "aws:eks:update:" + str(uuid4())
                ),
            )

        entry = JournalEntry(**fields)

        repository.append_entry(
            entry,
            expected_revision=dispatch.revision,
        )

        assert repository.get_latest(
            operation.operation_id
        ) == entry

    return event_id, operation.operation_id, entry


def endpoint(event_id, operation_id):
    return (
        f"/api/v1/recovery/{event_id}"
        f"/execution/{operation_id}/diagnostic"
    )


@pytest.mark.parametrize(
    "status,outcome",
    [
        (
            JournalStatus.HOLD,
            None,
        ),
        (
            JournalStatus.RECONCILE_REQUIRED,
            None,
        ),
        (
            JournalStatus.RESULT_RECORDED,
            JournalExecutionOutcome.FAILED,
        ),
        (
            JournalStatus.RESULT_RECORDED,
            JournalExecutionOutcome.UNKNOWN,
        ),
    ],
)
def test_diagnostic_status(
    isolated_db,
    client,
    status,
    outcome,
):
    event_id, operation_id, entry = create_journal(
        isolated_db,
        client,
        final_status=status,
        outcome=outcome,
    )

    before = snapshot(isolated_db)

    response = client.get(
        endpoint(event_id, operation_id)
    )

    assert response.status_code == 200, response.text

    result = response.json()

    assert result["event_id"] == event_id
    assert result["operation_id"] == operation_id
    assert result["status"] == status.value
    assert result["revision"] == entry.revision
    assert result["reason"]
    assert result["reason"] != entry.reason
    assert result["executor"] is None
    assert result["execution_evidence_reference"] is None

    assert result["outcome"] == (
        outcome.value if outcome else None
    )

    assert result["verified"] is False
    assert result["dispatch_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["lock_release_authorized"] is False

    assert snapshot(isolated_db) == before


def test_missing_operation(isolated_db, client):
    event_id = create_event(client)

    before = snapshot(isolated_db)

    response = client.get(
        endpoint(event_id, str(uuid4()))
    )

    assert response.status_code == 404, response.text
    assert snapshot(isolated_db) == before


def test_missing_event(isolated_db, client):
    before = snapshot(isolated_db)

    response = client.get(
        endpoint(str(uuid4()), str(uuid4()))
    )

    assert response.status_code == 404, response.text
    assert snapshot(isolated_db) == before


def test_unauthenticated(isolated_db):
    app = FastAPI()
    app.include_router(router)

    before = snapshot(isolated_db)

    with TestClient(app) as client:
        response = client.get(
            endpoint(str(uuid4()), str(uuid4()))
        )

    assert response.status_code == 401, response.text
    assert snapshot(isolated_db) == before


def test_invalid_identifier(isolated_db, client):
    before = snapshot(isolated_db)

    response = client.get(
        endpoint("x" * 129, str(uuid4()))
    )

    assert response.status_code == 422, response.text
    assert snapshot(isolated_db) == before


def test_cross_event_operation(isolated_db, client):
    other_event = create_event(client)

    event_id, operation_id, _ = create_journal(
        isolated_db,
        client,
        final_status=JournalStatus.HOLD,
    )

    assert event_id != other_event

    before = snapshot(isolated_db)

    response = client.get(
        endpoint(other_event, operation_id)
    )

    assert response.status_code == 404, response.text
    assert snapshot(isolated_db) == before



def test_invalid_admin_key(isolated_db):
    app = FastAPI()
    app.include_router(router)

    before = snapshot(isolated_db)

    with TestClient(
        app,
        headers={"X-Admin-API-Key": "invalid-synthetic-key"},
    ) as client:
        response = client.get(
            endpoint(str(uuid4()), str(uuid4()))
        )

    assert response.status_code in (401, 403)
    assert snapshot(isolated_db) == before


def test_corrupted_journal(isolated_db, client):
    event_id, operation_id, entry = create_journal(
        isolated_db,
        client,
        final_status=JournalStatus.HOLD,
    )

    # Deliberate corruption in the temporary test DB only.
    assert isolated_db.name == "diagnostic_test.db"

    with closing(sqlite3.connect(isolated_db)) as connection:
        triggers = connection.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'trigger'
              AND tbl_name = 'recovery_execution_journal'
            """
        ).fetchall()

        assert triggers

        for (name,) in triggers:
            quoted = name.replace('"', '""')
            connection.execute(
                f'DROP TRIGGER "{quoted}"'
            )

        cursor = connection.execute(
            """
            UPDATE recovery_execution_journal
            SET entry_json = ?
            WHERE operation_id = ?
              AND revision = ?
            """,
            ("{}", operation_id, entry.revision),
        )

        assert cursor.rowcount == 1
        connection.commit()

    before = snapshot(isolated_db)

    response = client.get(
        endpoint(event_id, operation_id)
    )

    assert response.status_code == 503, response.text

    assert response.json()["detail"] == (
        "Recovery diagnostic observation unavailable"
    )

    assert snapshot(isolated_db) == before


def test_sensitive_metadata_not_exposed(isolated_db, client):
    event_id, operation_id, entry = create_journal(
        isolated_db,
        client,
        final_status=JournalStatus.RESULT_RECORDED,
        outcome=JournalExecutionOutcome.FAILED,
    )

    before = snapshot(isolated_db)

    response = client.get(
        endpoint(event_id, operation_id)
    )

    assert response.status_code == 200, response.text

    result = response.json()

    assert entry.reason not in response.text
    assert entry.executor not in response.text

    assert str(
        entry.execution_evidence_reference
    ) not in response.text

    assert result["executor"] is None
    assert result["execution_evidence_reference"] is None
    assert result["outcome"] == "FAILED"

    assert result["dispatch_authorized"] is False
    assert result["promotion_authorized"] is False
    assert result["lock_release_authorized"] is False

    assert snapshot(isolated_db) == before
