const REASON_LABELS: Record<string, string> = {
  'Failure event received': '장애 이벤트 수신',
  'Test-only approval state': '테스트용 승인 상태',
  'Started': '복구 시작',
  'Verifying': '복구 결과 검증 시작',
  'Post-recovery health check failed': '복구 후 상태 점검 실패',
  'All verification checks passed': '모든 검증 항목 통과',

  'Recovery site unavailable':
    '복구 사이트를 사용할 수 없어 복구를 보류했습니다.',
  'Recovery site is not available':
    '복구 사이트의 사용 가능 여부가 확인되지 않았습니다.',
  'Primary fencing not confirmed':
    'Primary Fencing이 확인되지 않아 복구를 보류했습니다.',
  'Replication health not confirmed':
    '데이터 복제 상태가 확인되지 않아 복구를 보류했습니다.',

  'Mock safety checks passed; approval required':
    'Mock 안전성 검증을 통과했으며 승인이 필요합니다.',
  'Safety checks passed; manual approval required':
    '안전성 검증을 통과했으며 수동 승인이 필요합니다.',
  'Mock safety checks passed; automatic recovery selected':
    'Mock 안전성 검증을 통과하여 자동 복구가 선택되었습니다.',

  'Recovery verification failed; manual investigation required':
    '복구 검증에 실패하여 수동 조사가 필요합니다.',
  'Recovery verification evidence is incomplete':
    '복구 검증에 필요한 증거가 충분하지 않습니다.',
  'Standby infrastructure is not ready':
    '대기 인프라가 복구 준비 상태가 아닙니다.',
  'Standby readiness could not be verified':
    '대기 인프라의 준비 상태를 확인할 수 없습니다.',
}

export function getRecoveryReasonLabel(reason: string): string {
  if (!reason) return '별도 사유 없음'
  return REASON_LABELS[reason] ?? reason
}
