"""HTTP regression tests for diagnosis validation errors."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "case",
    [
        "diagnosis_result",
        "evidence",
        "context",
        "null",
        "array",
        "string",
        "number",
    ],
)
def test_invalid_diagnosis_returns_422_without_persistence(case):
    script = r"""
import json
import sqlite3
import sys

from fastapi.testclient import TestClient
from app.main import app
from app.db.database import DB_PATH, init_db

case = sys.argv[1]

base = {
    "event_id": "validation-http-event",
    "incident_id": "validation-http-incident",
    "failure_type": "SITE_OUTAGE",
    "source": "diagnosis-engine",
    "detected_at": "2026-11-20T18:00:00+09:00",
}

if case in ("diagnosis_result", "evidence", "context"):
    payload = {
        **base,
        case: {"extra_data": "X" * 9000},
    }
else:
    payload = {
        "null": None,
        "array": [],
        "string": "invalid",
        "number": 123,
    }[case]

init_db()

client = TestClient(app)

response = client.post(
    "/api/v1/diagnosis/events",
    content=json.dumps(payload),
    headers={
        "X-Diagnosis-API-Key": "test-diagnosis-key",
        "Content-Type": "application/json",
    },
)

assert response.status_code == 422, (
    f"{case}: HTTP {response.status_code}: {response.text[:300]}"
)

with sqlite3.connect(DB_PATH) as connection:
    events = connection.execute(
        "SELECT COUNT(*) FROM recovery_events"
    ).fetchone()[0]

    diagnoses = connection.execute(
        "SELECT COUNT(*) FROM diagnosis_event_history"
    ).fetchone()[0]

    locks = connection.execute(
        "SELECT COUNT(*) FROM recovery_execution_locks"
    ).fetchone()[0]

assert events == 0
assert diagnoses == 0
assert locks == 0
"""

    with tempfile.TemporaryDirectory(
        prefix="elderberry_validation_http_"
    ) as directory:
        env = os.environ.copy()
        env["ELDERBERRY_DB_PATH"] = str(Path(directory) / "test.db")
        env["ELDERBERRY_DIAGNOSIS_API_KEY"] = "test-diagnosis-key"
        env["ELDERBERRY_ADMIN_API_KEY"] = "test-admin-key"

        result = subprocess.run(
            [sys.executable, "-c", script, case],
            env=env,
            text=True,
            capture_output=True,
        )

        assert result.returncode == 0, (
            result.stdout + result.stderr
        )
