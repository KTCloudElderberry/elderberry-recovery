"""Authentication for diagnosis-engine event ingestion."""

import hmac
import os

from fastapi import Header, HTTPException


DIAGNOSIS_API_KEY_ENV = "ELDERBERRY_DIAGNOSIS_API_KEY"


def require_diagnosis_api_key(
    x_diagnosis_api_key: str | None = Header(default=None),
) -> None:
    """Reject unauthenticated diagnosis events (fail-closed)."""

    configured_key = os.environ.get(DIAGNOSIS_API_KEY_ENV)

    if not configured_key or not configured_key.strip():
        raise HTTPException(
            status_code=503,
            detail="Diagnosis API authentication is not configured",
        )

    if not x_diagnosis_api_key:
        raise HTTPException(
            status_code=401,
            detail="Invalid diagnosis API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    if not hmac.compare_digest(
        x_diagnosis_api_key,
        configured_key,
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid diagnosis API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )
