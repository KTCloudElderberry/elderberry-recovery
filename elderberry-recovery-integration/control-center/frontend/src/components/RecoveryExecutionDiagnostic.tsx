import { useEffect, useRef, useState } from 'react'
import { adminFetch } from '../api/adminAuth'

interface Diagnostic {
  event_id: string
  operation_id: string
  stage: string
  status: string
  revision: number
  recorded_at: string
  outcome: string | null
  execution_completed_at: string | null
  verified: boolean
}

interface DiagnosticProps {
  eventId: string
  operationId: string
  stage: string
  revision: number
}

const statusLabels: Record<string, string> = {
  INTENT_RECORDED: '실행 준비',
  DISPATCHING: '실행 요청 중',
  RESULT_RECORDED: '실행 결과 기록',
  VERIFIED: 'Journal 검증 완료',
  RECONCILE_REQUIRED: '실행 결과 확인 필요',
  HOLD: '복구 보류',
}

const outcomeLabels: Record<string, string> = {
  REQUESTED: '실행 요청 접수',
  COMMITTED: '실행 결과 커밋 기록',
  UPDATED: '변경 결과 기록',
  PROBE_RECORDED: '검증 요청 결과 기록',
  FAILED: '실행 실패',
  UNKNOWN: '실행 결과 불명확',
}

function diagnosticMessage(data: Diagnostic): string {
  if (data.outcome === 'FAILED') {
    return '복구 실행에 실패했습니다. 관리자의 확인이 필요합니다.'
  }

  if (data.outcome === 'UNKNOWN') {
    return '실행 결과가 불명확합니다. 실제 인프라 상태와 실행 결과를 확인해야 합니다.'
  }

  switch (data.status) {
    case 'HOLD':
      return '복구가 보류되었습니다. 안전 조건과 판단 이력을 확인하세요.'
    case 'RECONCILE_REQUIRED':
      return '기존 실행 결과를 확인하기 전 추가 복구 작업을 진행하면 안 됩니다.'
    case 'INTENT_RECORDED':
      return '복구 실행 의도가 기록되었습니다. 실제 실행 성공을 의미하지 않습니다.'
    case 'DISPATCHING':
      return '실행 요청 단계가 기록되었습니다. 실제 처리 결과를 확인해야 합니다.'
    case 'RESULT_RECORDED':
      return '실행 결과가 기록되었습니다. 최종 검증 완료를 의미하지 않습니다.'
    case 'VERIFIED':
      return '해당 작업의 Journal 검증 완료 상태가 기록되었습니다.'
    default:
      return '관리자의 추가 확인이 필요합니다.'
  }
}

function formatTime(value: string | null): string {
  if (!value) return '기록 없음'

  const date = new Date(value)

  return Number.isNaN(date.getTime())
    ? '시간 정보 확인 불가'
    : date.toLocaleString('ko-KR')
}

function responseError(status: number): string {
  switch (status) {
    case 401:
    case 403:
      return '관리자 인증을 확인해 주세요.'
    case 404:
      return '해당 작업의 진단 기록을 찾을 수 없습니다.'
    case 409:
      return '실행 기록이 변경되었습니다. 갱신 후 다시 조회해 주세요.'
    case 503:
      return '진단 정보를 안전하게 조회할 수 없습니다.'
    default:
      return `진단 조회 실패: HTTP ${status}`
  }
}

export default function RecoveryExecutionDiagnostic({
  eventId,
  operationId,
  stage,
  revision,
}: DiagnosticProps) {
  const [data, setData] = useState<Diagnostic | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [opened, setOpened] = useState(false)

  const requestRef = useRef<AbortController | null>(null)

  useEffect(() => {
    return () => {
      requestRef.current?.abort()
    }
  }, [])

  async function loadDiagnostic() {
    requestRef.current?.abort()

    const controller = new AbortController()
    requestRef.current = controller

    setOpened(true)
    setLoading(true)
    setError('')
    setData(null)

    try {
      const response = await adminFetch(
        `/api/v1/recovery/${encodeURIComponent(eventId)}` +
        `/execution/${encodeURIComponent(operationId)}/diagnostic`,
        {
          method: 'GET',
          signal: controller.signal,
        },
      )

      if (!response.ok) {
        throw new Error(responseError(response.status))
      }

      const result = await response.json()

      if (
        !result ||
        typeof result !== 'object' ||
        result.event_id !== eventId ||
        result.operation_id !== operationId ||
        result.stage !== stage ||
        result.revision !== revision ||
        !Number.isInteger(result.revision) ||
        result.revision < 0 ||
        !Object.hasOwn(statusLabels, result.status) ||
        typeof result.recorded_at !== 'string' ||
        (
          result.outcome !== null &&
          !Object.hasOwn(outcomeLabels, result.outcome)
        ) ||
        (
          result.execution_completed_at !== null &&
          typeof result.execution_completed_at !== 'string'
        ) ||
        typeof result.verified !== 'boolean' ||
        result.verified !== (result.status === 'VERIFIED') ||
        result.executor !== null ||
        result.execution_evidence_reference !== null ||
        result.dispatch_authorized !== false ||
        result.promotion_authorized !== false ||
        result.lock_release_authorized !== false
      ) {
        throw new Error(
          '진단 응답이 현재 실행 기록과 일치하지 않습니다. 갱신 후 다시 조회해 주세요.',
        )
      }

      if (!controller.signal.aborted) {
        setData({
          event_id: result.event_id,
          operation_id: result.operation_id,
          stage: result.stage,
          status: result.status,
          revision: result.revision,
          recorded_at: result.recorded_at,
          outcome: result.outcome,
          execution_completed_at: result.execution_completed_at,
          verified: result.verified,
        })
      }
    } catch (err: unknown) {
      if (!controller.signal.aborted) {
        setError(
          err instanceof Error &&
          (
            err.message.startsWith('진단 ') ||
            err.message.startsWith('관리자 인증') ||
            err.message.startsWith('해당 작업') ||
            err.message.startsWith('실행 기록')
          )
            ? err.message
            : '진단 정보를 불러오지 못했습니다.',
        )
      }
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false)
      }
    }
  }

  function closeDiagnostic() {
    requestRef.current?.abort()
    setOpened(false)
    setLoading(false)
    setData(null)
    setError('')
  }

  return (
    <div className="execution-diagnostic">
      <div className="execution-diagnostic-actions">
        <button
          type="button"
          className="control-button control-button-secondary"
          onClick={() => void loadDiagnostic()}
          disabled={loading}
        >
          {loading
            ? '조회 중...'
            : opened
              ? '진단 다시 조회'
              : '진단 상세 조회'}
        </button>

        {opened && (
          <button
            type="button"
            className="control-button control-button-secondary"
            onClick={closeDiagnostic}
          >
            닫기
          </button>
        )}
      </div>

      {opened && (
        <div
          className="execution-diagnostic-panel"
          aria-live="polite"
        >
          <strong>복구 실행 진단</strong>
          <small>읽기 전용 · Execution Journal 기반</small>

          {loading && <p>진단 기록을 조회하고 있습니다.</p>}

          {error && (
            <p role="alert" className="execution-warning">
              {error}
            </p>
          )}

          {data && (
            <>
              <dl className="execution-diagnostic-grid">
                <div>
                  <dt>Journal 상태</dt>
                  <dd>{statusLabels[data.status]}</dd>
                </div>

                <div>
                  <dt>실행 결과</dt>
                  <dd>
                    {data.outcome
                      ? outcomeLabels[data.outcome]
                      : '결과 기록 없음'}
                  </dd>
                </div>

                <div>
                  <dt>Revision</dt>
                  <dd>{data.revision}</dd>
                </div>

                <div>
                  <dt>Journal 검증 상태</dt>
                  <dd>
                    {data.verified ? '검증 완료 기록' : '미완료'}
                  </dd>
                </div>

                <div>
                  <dt>Journal 기록 시간</dt>
                  <dd>{formatTime(data.recorded_at)}</dd>
                </div>

                <div>
                  <dt>실행 완료 기록 시간</dt>
                  <dd>{formatTime(data.execution_completed_at)}</dd>
                </div>
              </dl>

              <div className="execution-diagnostic-message">
                <strong>진단 안내</strong>
                <p>{diagnosticMessage(data)}</p>
              </div>

              <small>
                원본 인프라 로그 및 민감정보는 표시하지 않습니다.
              </small>

              <small>
                복구 재실행, 강제 승격 및 Lock 해제 권한을 부여하지 않습니다.
              </small>
            </>
          )}
        </div>
      )}
    </div>
  )
}
