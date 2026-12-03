from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from app.db.database import init_db
from app.main import app
from app.models.readiness import ReadinessStatus, StandbyReadinessResult


ADMIN_KEY = "test-recovery-evaluation-admin-key"
DIAGNOSIS_KEY = "test-recovery-evaluation-diagnosis-key"


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setenv("ELDERBERRY_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("ELDERBERRY_DIAGNOSIS_API_KEY", DIAGNOSIS_KEY)
    monkeypatch.setenv("ELDERBERRY_ADMIN_MUTATIONS_ENABLED", "true")
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")
    monkeypatch.setenv("ELDERBERRY_NOTIFICATION_WORKER_ENABLED", "false")

    import app.db.database as database

    monkeypatch.setattr(database, "DB_PATH", tmp_path / "recovery.db")
    init_db()


def test_api_uses_injected_ready_provider(isolated_db):
    from app.api.recovery import get_readiness_provider

    provider = Mock(return_value=StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=["Mock readiness"],
    ))

    app.dependency_overrides[get_readiness_provider] = lambda: provider

    try:
        client = TestClient(app, headers={"X-Admin-API-Key": ADMIN_KEY})
        response = client.post(
            "/api/v1/recovery/evaluate",
            json={
                "event": {
                    "event_id": str(uuid4()),
                    "failure_type": "SITE_OUTAGE",
                    "source": "pytest-api-dependency",
                    "detected_at": datetime.now(timezone.utc).isoformat(),
                    "description": "Dependency injection test",
                },
                "context": {
                    "recovery_site_available": True,
                    "primary_fenced": True,
                    "replication_healthy": True,
                },
                "mode": "AUTO",
            },
        )

        assert response.status_code == 200
        assert response.json()["status"] == "HOLD"
        assert "trusted infrastructure evidence" in response.json()["reason"]
        provider.assert_called_once_with()
    finally:
        app.dependency_overrides.pop(get_readiness_provider, None)
