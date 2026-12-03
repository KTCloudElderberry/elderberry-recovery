"""Authentication for administrator-only operations."""

import hmac
import os

from fastapi import Header, HTTPException


ADMIN_API_KEY_ENV = "ELDERBERRY_ADMIN_API_KEY"
DIAGNOSIS_API_KEY_ENV = "ELDERBERRY_DIAGNOSIS_API_KEY"


def require_admin_api_key(
    x_admin_api_key: str | None = Header(default=None),
) -> str:
    """Authenticate an administrator using a separate API key."""

    configured_key = os.environ.get(ADMIN_API_KEY_ENV)
    diagnosis_key = os.environ.get(DIAGNOSIS_API_KEY_ENV)

    if not configured_key or not configured_key.strip():
        raise HTTPException(
            status_code=503,
            detail="Administrator authentication is not configured",
        )

    if (
        diagnosis_key
        and diagnosis_key.strip()
        and hmac.compare_digest(configured_key, diagnosis_key)
    ):
        raise HTTPException(
            status_code=503,
            detail="Administrator and diagnosis credentials must differ",
        )

    if not x_admin_api_key or not hmac.compare_digest(
        x_admin_api_key,
        configured_key,
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid administrator API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    return "admin"
