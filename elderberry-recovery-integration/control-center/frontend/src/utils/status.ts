const STATUS_LABELS: Record<string, string> = {
  DETECTED: '장애 감지',
  VALIDATING: '안전성 검증',
  HOLD: '복구 보류',
  WAITING_APPROVAL: '승인 대기',
  RECOVERING: '복구 진행 중',
  VERIFYING: '복구 결과 검증',
  COMPLETED: '복구 완료',
  FAILED: '복구 실패',
  ACTIVE: '정상 작동',
  READY: '준비 완료',
  UNKNOWN: '확인 불가',
  WARNING: '주의',
}

export function getStatusLabel(status: string): string {
  return STATUS_LABELS[status] ?? status
}

export function getFailureTypeLabel(type: string): string {
  const labels: Record<string, string> = {
    SITE_OUTAGE: '사이트 장애',
    RECOVERY_UNAVAILABLE: '복구 사이트 사용 불가',
  }

  return labels[type] ?? type
}

export function getSourceLabel(source: string): string {
  const labels: Record<string, string> = {
    'mock-monitor': 'Mock 모니터링',
    'api-integration-test': 'API 통합 테스트',
    'pytest-incident-guard': '안전성 테스트',
  }

  return labels[source] ?? source
}
