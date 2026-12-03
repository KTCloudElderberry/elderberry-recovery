"""End-to-end API tests for the two supported mock failure scenarios."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.recovery import router, get_readiness_provider
from app.db import database
from app.db.database import init_db


ADMIN_KEY = "test-recovery-evaluation-admin-key"
DIAGNOSIS_KEY = "test-recovery-evaluation-diagnosis-key"


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "scenario_e2e.db",
    )
    init_db()

    app = FastAPI()
    app.include_router(router)

    # Explicitly disable infrastructure collection in this mock demo.
    app.dependency_overrides[get_readiness_provider] = lambda: None

    with TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY}) as test_client:
        yield test_client


@pytest.mark.parametrize(
    "failure_type",
    ["SITE_OUTAGE", "RECOVERY_UNAVAILABLE"],
)
def test_failure_scenario_end_to_end(client, failure_type):
    event_id = str(uuid4())

    payload = {
        "event": {
            "event_id": event_id,
            "failure_type": failure_type,
            "source": "elderberry-e2e-demo",
            "detected_at": datetime.now(timezone.utc).isoformat(),
            "description": f"Mock {failure_type} scenario",
        },
        "context": {
            "recovery_site_available": (
                failure_type == "SITE_OUTAGE"
            ),
            "primary_fenced": True,
            "replication_healthy": True,
        },
        "mode": "AUTO",
    }

    # 1. Evaluate the failure.
    evaluation = client.post(
        "/api/v1/recovery/evaluate",
        json=payload,
    )

    assert evaluation.status_code == 200, evaluation.text
    assert evaluation.json()["status"] == "HOLD"

    # 2. Query the persisted recovery event.
    detail = client.get(
        f"/api/v1/recovery/{event_id}"
    )

    assert detail.status_code == 200
    assert detail.json()["event_id"] == event_id
    assert detail.json()["failure_type"] == failure_type
    assert detail.json()["status"] == "HOLD"

    # 3. Query the audit history.
    history = client.get(
        f"/api/v1/recovery/{event_id}/history"
    )

    assert history.status_code == 200
    assert [entry["to_status"] for entry in history.json()] == [
        "DETECTED",
        "VALIDATING",
        "HOLD",
    ]

    # 4. Verify the event appears in the event list.
    events = client.get("/api/v1/recovery/events")

    assert events.status_code == 200
    assert any(
        item["event_id"] == event_id
        for item in events.json()
    )

    # 5. HOLD must not acquire an execution lock.
    with database.get_connection() as connection:
        lock_count = connection.execute(
            "SELECT COUNT(*) FROM recovery_execution_locks"
        ).fetchone()[0]

    assert lock_count == 0
