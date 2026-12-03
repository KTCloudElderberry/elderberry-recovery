"""Serialize untrusted diagnosis metadata for SQLite persistence.

Diagnosis evidence is informational and never authorizes recovery.
"""

import json

from app.models.diagnosis import DiagnosisEventRequest


def serialize_diagnosis_payload(
    request: DiagnosisEventRequest,
) -> dict:
    """Convert validated diagnosis fields into database-ready values."""
    return {
        "status": request.status,
        "resolved_at": (
            request.resolved_at.isoformat()
            if request.resolved_at is not None
            else None
        ),
        "diagnosis_result_json": json.dumps(
            request.diagnosis_result.model_dump(mode="json"),
            ensure_ascii=False,
            allow_nan=False,
        ),
        "evidence_json": json.dumps(
            request.evidence.model_dump(mode="json"),
            ensure_ascii=False,
            allow_nan=False,
        ),
        "replication_lag_seconds": request.replication_lag_seconds,
        "ready_pods": request.ready_pods,
        "desired_pods": request.desired_pods,
        "context_json": json.dumps(
            request.context.model_dump(mode="json"),
            ensure_ascii=False,
            allow_nan=False,
        ),
    }
