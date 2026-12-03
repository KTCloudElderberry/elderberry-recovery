"""Notification API administrator authentication tests."""

import pytest
from fastapi.testclient import TestClient

import app.db.database as database
from app.main import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database,
        "DB_PATH",
        tmp_path / "notification_api_auth.db",
    )
    database.init_db()

    monkeypatch.delenv(
        "ELDERBERRY_ADMIN_API_KEY",
        raising=False,
    )
    monkeypatch.delenv(
        "ELDERBERRY_DIAGNOSIS_API_KEY",
        raising=False,
    )

    with TestClient(app) as test_client:
        yield test_client


def test_missing_admin_configuration(client):
    response = client.get("/api/v1/notifications")
    assert response.status_code == 503


def test_missing_admin_key(client, monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-key",
    )

    response = client.get("/api/v1/notifications")
    assert response.status_code == 401


def test_invalid_admin_key(client, monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-key",
    )

    response = client.get(
        "/api/v1/notifications",
        headers={"X-Admin-Api-Key": "wrong-key"},
    )

    assert response.status_code == 401


def test_valid_admin_key(client, monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_API_KEY",
        "test-admin-key",
    )

    response = client.get(
        "/api/v1/notifications",
        headers={"X-Admin-Api-Key": "test-admin-key"},
    )

    assert response.status_code == 200
    assert response.json() == []
