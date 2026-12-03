"""Korean display text for recovery notifications."""

REASON_TRANSLATIONS = {
    "Recovery site unavailable":
        "복구 사이트를 사용할 수 없습니다.",
    "Recovery site is not available":
        "복구 사이트가 사용 가능한 상태가 아닙니다.",
    "Primary fencing not confirmed":
        "운영 사이트 격리 여부가 확인되지 않았습니다.",
    "Replication health not confirmed":
        "데이터 복제 상태가 확인되지 않았습니다.",
    "Mock safety checks passed; approval required":
        "모의 안전성 검사를 통과했으며 승인이 필요합니다.",
    "Standby infrastructure is not ready":
        "대기 인프라가 준비되지 않았습니다.",
    "Standby readiness could not be verified":
        "대기 인프라 준비 상태를 확인할 수 없습니다.",
    (
        "Standby appears ready, but trusted infrastructure "
        "evidence and primary fencing are not verified"
    ):
        "대기 인프라는 준비된 것으로 보이지만, "
        "신뢰할 수 있는 인프라 증거와 운영 사이트 격리가 "
        "검증되지 않았습니다.",
    "Recovery verification failed; manual investigation required":
        "복구 검증에 실패하여 수동 조사가 필요합니다.",
    "Recovery verification evidence is incomplete":
        "복구 검증에 필요한 증거가 충분하지 않습니다.",
    (
        "Verification checks passed, but trusted recovery execution "
        "and completion evidence has not been established"
    ):
        "검증 검사는 통과했지만, 신뢰할 수 있는 복구 실행 및 "
        "완료 증거가 확보되지 않았습니다.",
    "Safety checks passed; manual approval required":
        "안전성 검사를 통과했으며 수동 승인이 필요합니다.",
    "Mock safety checks passed; automatic recovery selected":
        "모의 안전성 검사를 통과하여 자동 복구가 선택되었습니다.",
    "Recovery entered HOLD":
        "복구 상태가 보류(HOLD)로 전환되었습니다.",
    "Recovery entered FAILED":
        "복구 상태가 실패(FAILED)로 전환되었습니다.",
}

def localize_reason(reason: str) -> str:
    """Translate known reasons, including composite reasons."""
    if not reason:
        return "상세 사유가 제공되지 않았습니다."

    if reason in REASON_TRANSLATIONS:
        return REASON_TRANSLATIONS[reason]

    for action, label in (
        ("APPROVE", "승인 처리"),
        ("REJECT", "거절 처리"),
    ):
        prefix = action + " by "

        if reason.startswith(prefix):
            remainder = reason[len(prefix):]

            if ": " in remainder:
                operator, detail = remainder.split(": ", 1)

                if operator and detail:
                    return (
                        f"{label}\n"
                        f"처리자: {operator}\n"
                        f"입력 사유: {detail}"
                    )

    if "; " in reason:
        parts = reason.split("; ")

        translated = [
            REASON_TRANSLATIONS.get(part, part)
            for part in parts
        ]

        return "\n".join(translated)

    return reason


DELIVERY_STATUS_TRANSLATIONS = {
    "PENDING": "전송 대기",
    "SENDING": "전송 중",
    "SENT": "전송 완료",
    "FAILED": "전송 실패",
}


def localize_delivery_status(status: str) -> str:
    """Return a Korean display label for a delivery status."""
    return DELIVERY_STATUS_TRANSLATIONS.get(status, status)


def localize_delivery_error(error: str | None) -> str | None:
    """Translate only recognized delivery errors."""
    if error is None:
        return None

    normalized = error.strip().lower()

    if not normalized:
        return error

    if (
        "timed out" in normalized
        or "timeout" in normalized
    ):
        return "Discord 알림 전송 중 응답 시간이 초과되었습니다."

    if (
        "connection refused" in normalized
        or "connecterror" in normalized
        or "connection failed" in normalized
    ):
        return "Discord 서버에 연결하지 못했습니다."

    return error
