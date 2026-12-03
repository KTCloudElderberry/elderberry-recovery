"""Recovery notification APIs for the control center."""

from fastapi import APIRouter, Depends, HTTPException, Query
from app.core.admin_auth import require_admin_api_key
from app.core.admin_mutation_guard import (
    require_admin_mutations_enabled,
    notification_ack_enabled,
    admin_mutations_enabled,
)
from pydantic import BaseModel

from app.db.notification_repository import (
    acknowledge_notification,
    count_unacknowledged_notifications,
    get_notification_by_id,
    list_notifications,
    retry_failed_notification,
)
from app.services.notification_localization import (
    localize_delivery_error,
    localize_delivery_status,
    localize_reason,
)


router = APIRouter(
    prefix="/api/v1/notifications",
    tags=["notifications"],
    dependencies=[Depends(require_admin_api_key)],
)


class NotificationResponse(BaseModel):
    id: int
    event_id: str
    notification_type: str
    message: str
    message_ko: str
    delivery_status: str
    delivery_status_ko: str
    attempt_count: int
    created_at: str
    sent_at: str | None
    acknowledged_at: str | None
    last_error: str | None
    last_error_ko: str | None


@router.get("", response_model=list[NotificationResponse])
def get_notifications(limit: int = Query(50, ge=1, le=100)):
    notifications = list_notifications(limit=limit)

    return [
        {
            **{
                key: item[key]
                for key in NotificationResponse.model_fields
                if key not in {
                    "message_ko",
                    "delivery_status_ko",
                    "last_error_ko",
                }
            },
            "message_ko": localize_reason(item["message"]),
            "delivery_status_ko": localize_delivery_status(
                item["delivery_status"]
            ),
            "last_error_ko": localize_delivery_error(
                item["last_error"]
            ),
        }
        for item in notifications
    ]


@router.get("/unacknowledged-count")
def get_unacknowledged_count():
    return {
        "count": count_unacknowledged_notifications()
    }


@router.post("/{notification_id}/acknowledge")
def acknowledge_notification_api(notification_id: int):
    if notification_id == 0:
        raise HTTPException(
            status_code=422,
            detail="Invalid notification ID",
        )

    # Demo notifications use negative IDs and an isolated database.
    # Production notifications retain the original mutation guard.
    if notification_id > 0 and not (
        notification_ack_enabled() or admin_mutations_enabled()
    ):
        raise HTTPException(
            status_code=403,
            detail="Notification acknowledgement is disabled",
        )

    updated = acknowledge_notification(notification_id)

    if not updated:
        raise HTTPException(
            status_code=404,
            detail="Notification not found or already acknowledged",
        )

    return {
        "notification_id": notification_id,
        "acknowledged": True,
    }


@router.post(
    "/{notification_id}/retry",
    dependencies=[Depends(require_admin_mutations_enabled)],
)
def retry_notification_api(notification_id: int):
    """Queue an eligible failed notification for manual retry."""

    if notification_id < 1:
        raise HTTPException(
            status_code=422,
            detail="Invalid notification ID",
        )

    notification = get_notification_by_id(notification_id)

    if notification is None:
        raise HTTPException(
            status_code=404,
            detail="Notification not found",
        )

    if not retry_failed_notification(notification_id):
        raise HTTPException(
            status_code=409,
            detail="Notification is not eligible for retry",
        )

    return {
        "notification_id": notification_id,
        "delivery_status": "PENDING",
        "retry_queued": True,
    }
