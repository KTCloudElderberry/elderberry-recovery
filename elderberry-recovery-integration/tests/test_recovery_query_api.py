"""Integration tests for read-only recovery query endpoints."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.recovery import router
from app.db import database
from app.db.database import init_db
from app.db.repository import save_recovery_guarded
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryState, RecoveryStatus


ADMIN_KEY = "test-recovery-query-admin-key"
DIAGNOSIS_KEY = "test-recovery-query-diagnosis-key"


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "false")

    monkeypatch.setattr(database, "DB_PATH", tmp_path / "query_api.db")
    init_db()

    app = FastAPI()
    app.include_router(router)

    with TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY}) as test_client:
        yield test_client


def create_event(source="query-api-test"):
    event = FailureEvent(
        event_id=uuid4(),
        failure_type=FailureType.SITE_OUTAGE,
        source=source,
        detected_at=datetime.now(timezone.utc),
        description="Query API integration test",
    )

    history = [
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.DETECTED,
        ),
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.VALIDATING,
        ),
        RecoveryState(
            event_id=str(event.event_id),
            status=RecoveryStatus.HOLD,
            reason="Safety verification required",
        ),
    ]

    save_recovery_guarded(event, history[-1], history)
    return event


def test_list_events(client):
    create_event("first")
    create_event("second")

    response = client.get("/api/v1/recovery/events")

    assert response.status_code == 200
    assert len(response.json()) == 2


def test_list_events_limit(client):
    create_event("first")
    create_event("second")

    response = client.get("/api/v1/recovery/events?limit=1")

    assert response.status_code == 200
    assert len(response.json()) == 1


def test_get_event_detail(client):
    event = create_event()

    response = client.get(
        f"/api/v1/recovery/{event.event_id}"
    )

    assert response.status_code == 200
    assert response.json()["event_id"] == str(event.event_id)
    assert response.json()["status"] == "HOLD"


def test_get_event_history(client):
    event = create_event()

    response = client.get(
        f"/api/v1/recovery/{event.event_id}/history"
    )

    assert response.status_code == 200
    assert [item["to_status"] for item in response.json()] == [
        "DETECTED",
        "VALIDATING",
        "HOLD",
    ]


def test_missing_event_returns_404(client):
    response = client.get(
        f"/api/v1/recovery/{uuid4()}"
    )

    assert response.status_code == 404


def test_missing_history_returns_404(client):
    response = client.get(
        f"/api/v1/recovery/{uuid4()}/history"
    )

    assert response.status_code == 404


@pytest.mark.parametrize("limit", [0, -1, 101])
def test_invalid_limit_returns_422(client, limit):
    response = client.get(
        f"/api/v1/recovery/events?limit={limit}"
    )

    assert response.status_code == 422


def test_existing_evaluate_route_preserved(client):
    routes = {
        (route.path, method)
        for route in router.routes
        for method in getattr(route, "methods", set())
    }

    assert ("/api/v1/recovery/evaluate", "POST") in routes
