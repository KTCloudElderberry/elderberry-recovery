"""Dispatch one queued recovery notification."""

from app.db.notification_repository import (
    claim_pending_notification,
    mark_notification_failed,
    mark_notification_sent,
)
from app.services.discord_webhook import (
    DiscordDeliveryError,
    send_discord_notification,
)


def dispatch_one_notification() -> str:
    """Process at most one pending notification.

    Returns:
        EMPTY: no pending notification
        SENT: notification delivered and recorded
        FAILED: delivery failed and failure recorded
    """

    notification = claim_pending_notification()

    if notification is None:
        return "EMPTY"

    notification_id = notification["id"]

    try:
        send_discord_notification(notification)

    except DiscordDeliveryError as exc:
        updated = mark_notification_failed(
            notification_id,
            str(exc),
        )

        if not updated:
            raise RuntimeError(
                "Notification failure state update failed"
            )

        return "FAILED"

    except Exception:
        updated = mark_notification_failed(
            notification_id,
            "Unexpected notification delivery error",
        )

        if not updated:
            raise RuntimeError(
                "Notification unexpected failure state update failed"
            ) from None

        return "FAILED"

    updated = mark_notification_sent(notification_id)

    if not updated:
        raise RuntimeError(
            "Notification success state update failed"
        )

    return "SENT"
