"""Tests for diagnosis API key authentication."""

import pytest
from fastapi import HTTPException

from app.core.diagnosis_auth import (
    DIAGNOSIS_API_KEY_ENV,
    require_diagnosis_api_key,
)


def test_auth_rejects_unconfigured_key(monkeypatch):
    monkeypatch.delenv(DIAGNOSIS_API_KEY_ENV, raising=False)

    with pytest.raises(HTTPException) as error:
        require_diagnosis_api_key("some-key")

    assert error.value.status_code == 503


def test_auth_rejects_blank_configured_key(monkeypatch):
    monkeypatch.setenv(DIAGNOSIS_API_KEY_ENV, "   ")

    with pytest.raises(HTTPException) as error:
        require_diagnosis_api_key("some-key")

    assert error.value.status_code == 503


def test_auth_rejects_missing_request_key(monkeypatch):
    monkeypatch.setenv(DIAGNOSIS_API_KEY_ENV, "valid-test-key")

    with pytest.raises(HTTPException) as error:
        require_diagnosis_api_key(None)

    assert error.value.status_code == 401


def test_auth_rejects_invalid_request_key(monkeypatch):
    monkeypatch.setenv(DIAGNOSIS_API_KEY_ENV, "valid-test-key")

    with pytest.raises(HTTPException) as error:
        require_diagnosis_api_key("invalid-test-key")

    assert error.value.status_code == 401


def test_auth_accepts_valid_request_key(monkeypatch):
    monkeypatch.setenv(DIAGNOSIS_API_KEY_ENV, "valid-test-key")

    result = require_diagnosis_api_key("valid-test-key")

    assert result is None
