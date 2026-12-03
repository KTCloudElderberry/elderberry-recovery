"""Regression tests for bounded diagnosis input."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.models.diagnosis import DiagnosisEventRequest


BASE = {
    "event_id": "limit-test-event",
    "incident_id": "limit-test-incident",
    "failure_type": "SITE_OUTAGE",
    "source": "diagnosis-engine",
    "detected_at": "2026-11-20T17:30:00+09:00",
}


def test_valid_diagnosis_payload():
    request = DiagnosisEventRequest.model_validate(BASE)
    assert request.event_id == "limit-test-event"


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "x" * 129),
        ("incident_id", "x" * 129),
        ("source", "x" * 129),
        ("description", "x" * 2049),
    ],
)
def test_oversized_text_fields_rejected(field, value):
    with pytest.raises(ValidationError):
        DiagnosisEventRequest.model_validate({
            **BASE,
            field: value,
        })


def test_too_many_alerts_rejected():
    with pytest.raises(ValidationError):
        DiagnosisEventRequest.model_validate({
            **BASE,
            "diagnosis_result": {
                "alerts": ["alert"] * 33,
            },
        })


def test_oversized_alert_rejected():
    with pytest.raises(ValidationError):
        DiagnosisEventRequest.model_validate({
            **BASE,
            "diagnosis_result": {
                "alerts": ["x" * 129],
            },
        })


@pytest.mark.parametrize(
    "field",
    ["diagnosis_result", "evidence", "context"],
)
def test_oversized_json_object_rejected(field):
    with pytest.raises(ValidationError):
        DiagnosisEventRequest.model_validate({
            **BASE,
            field: {"large_extra_field": "x" * 9000},
        })


def test_http_request_limit_and_no_persistence():
    script = r"""
import json
import sqlite3

from fastapi.testclient import TestClient
from app.main import app
from app.db.database import DB_PATH

client = TestClient(app)
url = "/api/v1/diagnosis/events"
headers = {"X-Diagnosis-API-Key": "test-diagnosis-key"}

base = {
    "event_id": "http-limit-event",
    "incident_id": "http-limit-incident",
    "failure_type": "SITE_OUTAGE",
    "source": "diagnosis-engine",
    "detected_at": "2026-11-20T17:30:00+09:00",
}

valid = client.post(url, json=base, headers=headers)
assert valid.status_code == 200, valid.text

oversized = client.post(
    url,
    content=json.dumps({
        **base,
        "event_id": "oversized-event",
        "description": "x" * 40000,
    }).encode("utf-8"),
    headers={
        **headers,
        "Content-Type": "application/json",
    },
)
assert oversized.status_code == 413, oversized.text

invalid = client.post(
    url,
    content=b'{"event_id":',
    headers={
        **headers,
        "Content-Type": "application/json",
    },
)
assert invalid.status_code == 422, invalid.text

with sqlite3.connect(DB_PATH) as connection:
    events = connection.execute(
        "SELECT COUNT(*) FROM recovery_events"
    ).fetchone()[0]

    diagnoses = connection.execute(
        "SELECT COUNT(*) FROM diagnosis_event_history"
    ).fetchone()[0]

    status = connection.execute(
        "SELECT status FROM recovery_events"
    ).fetchone()[0]

    locks = connection.execute(
        "SELECT COUNT(*) FROM recovery_execution_locks"
    ).fetchone()[0]

assert events == 1
assert diagnoses == 1
assert status == "HOLD"
assert locks == 0
"""

    with tempfile.TemporaryDirectory(
        prefix="elderberry_input_limits_"
    ) as directory:
        env = os.environ.copy()
        env["ELDERBERRY_DB_PATH"] = str(Path(directory) / "test.db")
        env["ELDERBERRY_DIAGNOSIS_API_KEY"] = "test-diagnosis-key"
        env["ELDERBERRY_ADMIN_API_KEY"] = "test-admin-key"

        result = subprocess.run(
            [sys.executable, "-c", script],
            env=env,
            text=True,
            capture_output=True,
        )

        assert result.returncode == 0, (
            result.stdout + result.stderr
        )
