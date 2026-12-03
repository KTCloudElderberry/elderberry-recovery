"""Isolated HTTP tests for administrator mutation restrictions."""

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from app.core.admin_auth import require_admin_api_key
from app.core.diagnosis_auth import require_diagnosis_api_key
from app.core.admin_mutation_guard import (
    require_admin_mutations_enabled,
)


ADMIN_KEY = "test-mutation-admin-key"
DIAGNOSIS_KEY = "test-mutation-diagnosis-key"

ADMIN_ENV = "ELDERBERRY_ADMIN_API_KEY"
DIAGNOSIS_ENV = "ELDERBERRY_DIAGNOSIS_API_KEY"
MUTATION_ENV = "ELDERBERRY_ADMIN_MUTATIONS_ENABLED"

ADMIN_HEADERS = {"X-Admin-API-Key": ADMIN_KEY}
DIAGNOSIS_HEADERS = {"X-Diagnosis-API-Key": DIAGNOSIS_KEY}


@pytest.fixture
def environment(monkeypatch):
    monkeypatch.setenv(ADMIN_ENV, ADMIN_KEY)
    monkeypatch.setenv(DIAGNOSIS_ENV, DIAGNOSIS_KEY)
    monkeypatch.delenv(MUTATION_ENV, raising=False)

    calls = {
        "mutation": 0,
        "query": 0,
        "diagnosis": 0,
    }

    app = FastAPI()

    @app.post("/test/admin/mutation")
    def mutation(
        actor: str = Depends(require_admin_mutations_enabled),
    ):
        calls["mutation"] += 1
        return {"actor": actor}

    @app.get("/test/admin/query")
    def query(
        actor: str = Depends(require_admin_api_key),
    ):
        calls["query"] += 1
        return {"actor": actor}

    @app.post("/test/diagnosis/events")
    def diagnosis(
        authenticated=Depends(require_diagnosis_api_key),
    ):
        calls["diagnosis"] += 1
        return {"accepted": True}

    with TestClient(app) as client:
        yield client, calls


@pytest.mark.parametrize(
    "value",
    [None, "false", "", "invalid", "1", " true "],
)
def test_mutations_disabled_by_default(
    environment, monkeypatch, value
):
    client, calls = environment

    if value is not None:
        monkeypatch.setenv(MUTATION_ENV, value)

    response = client.post(
        "/test/admin/mutation",
        headers=ADMIN_HEADERS,
    )

    assert response.status_code == 403
    assert response.json()["detail"] == (
        "Administrator mutations are disabled"
    )
    assert calls["mutation"] == 0


@pytest.mark.parametrize("value", ["true", "TRUE", "True"])
def test_explicitly_enabled_mutations(
    environment, monkeypatch, value
):
    client, calls = environment
    monkeypatch.setenv(MUTATION_ENV, value)

    response = client.post(
        "/test/admin/mutation",
        headers=ADMIN_HEADERS,
    )

    assert response.status_code == 200
    assert response.json() == {"actor": "admin"}
    assert calls["mutation"] == 1


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"X-Admin-API-Key": "wrong-key"},
        {"X-Admin-API-Key": DIAGNOSIS_KEY},
        DIAGNOSIS_HEADERS,
    ],
)
def test_invalid_credentials_rejected(
    environment, monkeypatch, headers
):
    client, calls = environment
    monkeypatch.setenv(MUTATION_ENV, "true")

    response = client.post(
        "/test/admin/mutation",
        headers=headers,
    )

    assert response.status_code == 401
    assert calls["mutation"] == 0


@pytest.mark.parametrize("value", [None, "", DIAGNOSIS_KEY])
def test_invalid_server_credentials(
    environment, monkeypatch, value
):
    client, calls = environment
    monkeypatch.setenv(MUTATION_ENV, "true")

    if value is None:
        monkeypatch.delenv(ADMIN_ENV)
    else:
        monkeypatch.setenv(ADMIN_ENV, value)

    response = client.post(
        "/test/admin/mutation",
        headers=ADMIN_HEADERS,
    )

    assert response.status_code == 503
    assert calls["mutation"] == 0


def test_authentication_precedes_mutation_policy(environment):
    client, calls = environment

    response = client.post("/test/admin/mutation")

    assert response.status_code == 401
    assert calls["mutation"] == 0


def test_mutation_can_be_disabled_again(
    environment, monkeypatch
):
    client, calls = environment

    monkeypatch.setenv(MUTATION_ENV, "true")

    first = client.post(
        "/test/admin/mutation",
        headers=ADMIN_HEADERS,
    )

    assert first.status_code == 200
    assert calls["mutation"] == 1

    monkeypatch.setenv(MUTATION_ENV, "false")

    second = client.post(
        "/test/admin/mutation",
        headers=ADMIN_HEADERS,
    )

    assert second.status_code == 403
    assert calls["mutation"] == 1


def test_admin_query_remains_available(environment):
    client, calls = environment

    response = client.get(
        "/test/admin/query",
        headers=ADMIN_HEADERS,
    )

    assert response.status_code == 200
    assert calls["query"] == 1
    assert calls["mutation"] == 0


def test_unauthenticated_query_rejected(environment):
    client, calls = environment

    response = client.get("/test/admin/query")

    assert response.status_code == 401
    assert calls["query"] == 0


@pytest.mark.parametrize(
    "headers, expected_status, expected_calls",
    [
        (DIAGNOSIS_HEADERS, 200, 1),
        ({}, 401, 0),
        ({"X-Diagnosis-API-Key": ADMIN_KEY}, 401, 0),
    ],
)
def test_diagnosis_authentication_remains_independent(
    environment, headers, expected_status, expected_calls
):
    client, calls = environment

    response = client.post(
        "/test/diagnosis/events",
        headers=headers,
    )

    assert response.status_code == expected_status
    assert calls["diagnosis"] == expected_calls
    assert calls["mutation"] == 0
