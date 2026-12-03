"""Server-side guard for administrator mutation requests."""

import os

from fastapi import Depends, HTTPException

from app.core.admin_auth import require_admin_api_key


def admin_mutations_enabled() -> bool:
    """Allow administrator mutations only when explicitly enabled."""
    return (
        os.getenv(
            "ELDERBERRY_ADMIN_MUTATIONS_ENABLED", ""
        ).lower() == "true"
    )


def require_admin_mutations_enabled(
    actor: str = Depends(require_admin_api_key),
) -> str:
    """Authenticate the administrator before checking write permission."""
    if not admin_mutations_enabled():
        raise HTTPException(
            status_code=403,
            detail="Administrator mutations are disabled",
        )

    return actor


def notification_ack_enabled() -> bool:
    """Allow notification acknowledgement independently."""
    return (
        os.getenv(
            "ELDERBERRY_NOTIFICATION_ACK_ENABLED", ""
        ).lower() == "true"
    )


def require_notification_ack_enabled(
    actor: str = Depends(require_admin_api_key),
) -> str:
    """Authenticate before allowing notification acknowledgement."""
    if not (
        notification_ack_enabled()
        or admin_mutations_enabled()
    ):
        raise HTTPException(
            status_code=403,
            detail="Notification acknowledgement is disabled",
        )

    return actor
