"""Tests for administrator API key authentication."""

import pytest
from fastapi import HTTPException

from app.core.admin_auth import (
    ADMIN_API_KEY_ENV,
    DIAGNOSIS_API_KEY_ENV,
    require_admin_api_key,
)


@pytest.fixture(autouse=True)
def clean_auth_environment(monkeypatch):
    monkeypatch.delenv(ADMIN_API_KEY_ENV, raising=False)
    monkeypatch.delenv(DIAGNOSIS_API_KEY_ENV, raising=False)


def test_missing_admin_configuration_returns_503():
    with pytest.raises(HTTPException) as error:
        require_admin_api_key("any-key")

    assert error.value.status_code == 503


def test_blank_admin_configuration_returns_503(monkeypatch):
    monkeypatch.setenv(ADMIN_API_KEY_ENV, "   ")

    with pytest.raises(HTTPException) as error:
        require_admin_api_key("any-key")

    assert error.value.status_code == 503


def test_missing_request_key_returns_401(monkeypatch):
    monkeypatch.setenv(ADMIN_API_KEY_ENV, "admin-secret")

    with pytest.raises(HTTPException) as error:
        require_admin_api_key(None)

    assert error.value.status_code == 401


def test_invalid_request_key_returns_401(monkeypatch):
    monkeypatch.setenv(ADMIN_API_KEY_ENV, "admin-secret")

    with pytest.raises(HTTPException) as error:
        require_admin_api_key("incorrect-key")

    assert error.value.status_code == 401


def test_valid_admin_key_returns_actor(monkeypatch):
    monkeypatch.setenv(ADMIN_API_KEY_ENV, "admin-secret")
    monkeypatch.setenv(
        DIAGNOSIS_API_KEY_ENV,
        "different-diagnosis-secret",
    )

    actor = require_admin_api_key("admin-secret")

    assert actor == "admin"


def test_reused_diagnosis_key_returns_503(monkeypatch):
    monkeypatch.setenv(ADMIN_API_KEY_ENV, "shared-secret")
    monkeypatch.setenv(
        DIAGNOSIS_API_KEY_ENV,
        "shared-secret",
    )

    with pytest.raises(HTTPException) as error:
        require_admin_api_key("shared-secret")

    assert error.value.status_code == 503
