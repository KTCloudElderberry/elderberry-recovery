"""Discord Webhook delivery for recovery alerts."""

import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urlparse

import httpx

from app.services.notification_localization import localize_reason


ENV_NAME = "ELDERBERRY_DISCORD_WEBHOOK_URL"


class DiscordDeliveryError(Exception):
    """Discord delivery failed without exposing credentials."""


def load_discord_webhook_url() -> str:
    """Load Discord Webhook URL from environment or local .env."""

    url = os.environ.get(ENV_NAME)

    if not url:
        env_path = Path(__file__).resolve().parents[2] / ".env"

        if env_path.exists():
            for line in env_path.read_text().splitlines():
                if line.startswith(f"{ENV_NAME}="):
                    url = line.split("=", 1)[1].strip()
                    if (
                        len(url) >= 2
                        and url[0] == url[-1]
                        and url[0] in ("\\\\", '"', "'")
                    ):
                        url = url[1:-1]
                    break

    if not url:
        raise DiscordDeliveryError(
            "Discord Webhook URL is not configured"
        )

    parsed = urlparse(url)

    if (
        parsed.scheme != "https"
        or parsed.hostname not in {"discord.com", "discordapp.com"}
        or not parsed.path.startswith("/api/webhooks/")
        or parsed.username is not None
        or parsed.password is not None
        or parsed.port is not None
        or parsed.query
        or parsed.fragment
    ):
        raise DiscordDeliveryError(
            "Discord Webhook URL configuration is invalid"
        )

    return url



def format_notification_time(value) -> str:
    """Display aware timestamps in KST without inventing timezone."""
    if not isinstance(value, str) or not value.strip():
        return "확인 불가"

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return "확인 불가 (시간대 미확인)"

        return parsed.astimezone(
            timezone(timedelta(hours=9))
        ).strftime("%Y-%m-%d %H:%M:%S KST")
    except (ValueError, OverflowError):
        return "확인 불가"


def send_discord_notification(
    notification: dict,
    *,
    client: httpx.Client | None = None,
) -> None:
    """Send one recovery notification to Discord."""

    webhook_url = load_discord_webhook_url()

    notification_type = notification["notification_type"]
    event_id = notification["event_id"]
    message = localize_reason(notification["message"])

    if notification_type == "RECOVERY_FAILED":
        title = "🚨 엘더베리 복구 엔진 - 복구 실패"
        status_label = "실패(FAILED)"
    elif notification_type == "RECOVERY_HOLD":
        title = "⚠️ 엘더베리 복구 엔진 - 복구 보류"
        status_label = "보류(HOLD)"
    else:
        raise DiscordDeliveryError(
            "Unsupported recovery notification type"
        )

    detected_at = format_notification_time(
        notification.get("detected_at")
    )
    created_at = format_notification_time(
        notification.get("created_at")
    )

    content = (
        f"{title}\n"
        f"이벤트 ID: {event_id}\n"
        f"복구 상태: {status_label}\n"
        f"장애 감지 시각: {detected_at}\n"
        f"알림 생성 시각: {created_at}\n"
        "대응 안내: 관제 시스템의 장애 이벤트 및 알림 센터를 확인하세요.\n"
        f"사유: {message}"
    )

    payload = {
        "username": "엘더베리 복구 엔진",
        "content": content[:1900],
        "allowed_mentions": {"parse": []},
    }

    try:
        if client is None:
            with httpx.Client(
                timeout=5.0,
                follow_redirects=False,
                trust_env=False,
            ) as http_client:
                response = http_client.post(
                    webhook_url,
                    json=payload,
                )
        else:
            response = client.post(
                webhook_url,
                json=payload,
                timeout=5.0,
                follow_redirects=False,
            )

        if response.status_code not in (200, 204):
            raise DiscordDeliveryError(
                f"Discord delivery failed: HTTP {response.status_code}"
            )

    except httpx.RequestError:
        raise DiscordDeliveryError(
            "Discord delivery failed: network or timeout error"
        ) from None
