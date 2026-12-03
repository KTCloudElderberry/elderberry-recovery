"""Diagnosis-engine event ingestion API."""

import sqlite3

from fastapi import APIRouter, Depends, HTTPException, Request

from app.core.diagnosis_auth import require_diagnosis_api_key
from app.db.database import init_db
from app.db.recovery_query_repository import (
    get_recovery_event_by_incident_id,
    save_followup_diagnosis_event,
)
from app.db.repository import (
    RecoveryLockConflict,
    save_recovery_guarded,
)
from app.models.diagnosis import DiagnosisEventRequest
from app.services.diagnosis_payload import serialize_diagnosis_payload
from app.services.diagnosis_adapter import (
    to_failure_event,
    get_recovery_mode,
    get_untrusted_safety_context,
)
from app.services.recovery_evaluation_service import (
    evaluate_recovery_event,
)


router = APIRouter(
    prefix="/api/v1/diagnosis",
    tags=["Diagnosis Integration"],
    dependencies=[Depends(require_diagnosis_api_key)],
)


@router.post("/events")
async def receive_diagnosis_event(
    request: Request,
):
    """Accept an incident without trusting external safety claims."""
    from fastapi.exceptions import RequestValidationError
    from pydantic import ValidationError
    import json
    import hashlib

    def reject_duplicate_keys(pairs):
        result = {}

        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value

        return result

    def reject_constant(value):
        raise ValueError("Invalid JSON constant")

    def conflict_detail(code, message, retryable):
        detail = {
            "code": code,
            "message": message,
            "retryable": retryable,
        }

        if retryable:
            detail["retry_after_seconds"] = 30

        return detail

    max_bytes = 32 * 1024
    chunks = []
    total_bytes = 0

    async for chunk in request.stream():
        total_bytes += len(chunk)

        if total_bytes > max_bytes:
            raise HTTPException(
                status_code=413,
                detail="Diagnosis request exceeds 32 KiB",
            )

        chunks.append(chunk)

    try:
        raw = json.loads(
            b"".join(chunks),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )

        canonical_body = json.dumps(
            raw,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )

        payload_hash = hashlib.sha256(
            canonical_body.encode("utf-8")
        ).hexdigest()
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(
            status_code=422,
            detail="Invalid diagnosis JSON",
        )

    try:
        diagnosis_request = DiagnosisEventRequest.model_validate(raw)
    except ValidationError as error:
        raise RequestValidationError(error.errors(include_context=False)) from error

    request = diagnosis_request
    init_db()

    diagnosis_payload = serialize_diagnosis_payload(request)
    diagnosis_payload["payload_sha256"] = payload_hash
    event = to_failure_event(request)

    result, existing = save_followup_diagnosis_event(
        external_event_id=request.event_id,
        incident_id=request.incident_id,
        failure_type=event.failure_type.value,
        source=request.source,
        detected_at=request.detected_at.isoformat(),
        diagnosis_payload=diagnosis_payload,
    )

    if result == "conflict":
        raise HTTPException(
            status_code=409,
            detail=conflict_detail(
                "EVENT_ID_CONFLICT",
                "Diagnosis event conflicts with existing history",
                False,
            ),
        )

    if result in ("created", "duplicate"):
        if existing is None:
            raise HTTPException(
                status_code=500,
                detail="Diagnosis history references missing recovery event",
            )

        return {
            "accepted": True,
            "duplicate": result == "duplicate",
            "event": existing,
        }

    if request.status == "resolved":
        raise HTTPException(
            status_code=409,
            detail=conflict_detail(
                "INCIDENT_NOT_FOUND",
                "Incident not found",
                True,
            ),
        )

    import os
    from app.models.recovery import (
        RecoveryState,
        RecoveryStatus,
    )

    automatic_reservation = (
        os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) == "true"
        and event.failure_type.value == "SITE_OUTAGE"
        and request.status == "firing"
    )

    if automatic_reservation:

        history = [
            RecoveryState(
                event_id=str(event.event_id),
                status=RecoveryStatus.DETECTED,
                reason="Diagnosis event received",
            ),
            RecoveryState(
                event_id=str(event.event_id),
                status=RecoveryStatus.VALIDATING,
                reason=(
                    "Automatic recovery reserved; "
                    "trusted stage safety evaluation pending"
                ),
            ),
        ]

        state = history[-1]

    else:

        state, history = evaluate_recovery_event(
            event,
            get_untrusted_safety_context(request),
            get_recovery_mode(request),
            readiness_provider=None,
        )

    try:
        save_recovery_guarded(
            event,
            state,
            history,
            incident_id=request.incident_id,
            external_event_id=request.event_id,
            diagnosis_payload=diagnosis_payload,
            automatic_reservation=automatic_reservation,
        )
    except RecoveryLockConflict as error:
        raise HTTPException(
            status_code=409,
            detail=conflict_detail(
                "GLOBAL_RECOVERY_LOCKED",
                "Global recovery lock is active",
                True,
            ),
        ) from error
    except sqlite3.IntegrityError as error:
        # A concurrent request may have created the incident.
        # Reconcile the external event ID under a new DB transaction.
        result, existing = save_followup_diagnosis_event(
            external_event_id=request.event_id,
            incident_id=request.incident_id,
            failure_type=event.failure_type.value,
            source=request.source,
            detected_at=request.detected_at.isoformat(),
            diagnosis_payload=diagnosis_payload,
        )

        if result == "conflict":
            raise HTTPException(
                status_code=409,
                detail=conflict_detail(
                "EVENT_ID_CONFLICT",
                "Diagnosis event conflicts with existing history",
                False,
            ),
            ) from error

        if result in ("created", "duplicate"):
            if existing is None:
                raise HTTPException(
                    status_code=500,
                    detail="Diagnosis history references missing recovery event",
                ) from error

            return {
                "accepted": True,
            "duplicate": result == "duplicate",
                "event": existing,
            }

        raise HTTPException(
            status_code=409,
            detail=conflict_detail(
                "RECOVERY_DATABASE_CONSTRAINT_FAILED",
                "Recovery event database constraint failed",
                False,
            ),
        ) from error

    saved = get_recovery_event_by_incident_id(
        request.incident_id
    )

    return {
        "accepted": True,
        "duplicate": False,
        "event": saved,
    }
