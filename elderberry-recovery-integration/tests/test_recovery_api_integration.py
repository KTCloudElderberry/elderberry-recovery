from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

import app.db.database as database
from app.api.recovery import router
from fastapi import FastAPI


ADMIN_KEY = "test-recovery-evaluation-admin-key"
DIAGNOSIS_KEY = "test-recovery-evaluation-diagnosis-key"


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    db_path = tmp_path / "recovery_test.db"
    monkeypatch.setattr(database, "DB_PATH", db_path)
    database.init_db()
    return db_path


@pytest.mark.parametrize("mode", ["AUTO", "MANUAL"])
def test_api_holds_unverified_recovery(isolated_db, mode):
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY})

    event_id = str(uuid4())
    response = client.post(
        "/api/v1/recovery/evaluate",
        json={
            "event": {
                "event_id": event_id,
                "failure_type": "SITE_OUTAGE",
                "source": "pytest-api",
                "detected_at": datetime.now(timezone.utc).isoformat(),
                "description": "Mock site outage",
            },
            "context": {
                "recovery_site_available": True,
                "primary_fenced": True,
                "replication_healthy": True,
            },
            "mode": mode,
        },
    )

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "HOLD"

    with database.get_connection() as connection:
        event = connection.execute(
            "SELECT status FROM recovery_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()

        audit = connection.execute(
            """
            SELECT from_status, to_status
            FROM recovery_audit_logs
            WHERE event_id = ?
            ORDER BY id
            """,
            (event_id,),
        ).fetchall()

        locks = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert event is not None
    assert event["status"] == "HOLD"
    assert [(row["from_status"], row["to_status"]) for row in audit] == [
        (None, "DETECTED"),
        ("DETECTED", "VALIDATING"),
        ("VALIDATING", "HOLD"),
    ]
    assert locks == 0


def test_api_rejects_duplicate_event_without_duplicate_audit(isolated_db):
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY})

    event_id = str(uuid4())
    payload = {
        "event": {
            "event_id": event_id,
            "failure_type": "SITE_OUTAGE",
            "source": "pytest-duplicate",
            "detected_at": datetime.now(timezone.utc).isoformat(),
            "description": "Duplicate event test",
        },
        "context": {
            "recovery_site_available": True,
            "primary_fenced": True,
            "replication_healthy": True,
        },
        "mode": "AUTO",
    }

    first = client.post("/api/v1/recovery/evaluate", json=payload)
    second = client.post("/api/v1/recovery/evaluate", json=payload)

    assert first.status_code == 200, first.text
    assert first.json()["status"] == "HOLD"
    assert second.status_code == 409, second.text

    with database.get_connection() as connection:
        event_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

        audit_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_audit_logs WHERE event_id = ?",
            (event_id,),
        ).fetchone()[0]

        lock_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert event_count == 1
    assert audit_count == 3
    assert lock_count == 0
