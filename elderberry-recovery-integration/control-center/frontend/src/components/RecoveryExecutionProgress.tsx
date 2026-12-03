import { useEffect, useState } from 'react'
import { adminFetch } from '../api/adminAuth'
import { getRecoveryReasonLabel } from '../utils/recoveryReason'
import RecoveryExecutionDiagnostic from './RecoveryExecutionDiagnostic'
import './RecoveryExecutionProgress.css'

interface ExecutionStage {
  stage: string
  status: string
  verified: boolean
  operation_id: string | null
  revision: number | null
  recorded_at: string | null
}

interface ExecutionProgress {
  event_id: string
  incident_id: string
  status: string
  reason: string
  global_lock_active: boolean
  global_lock_owned: boolean
  lock_acquired_at: string | null
  stages: ExecutionStage[]
  execution_history: ExecutionStage[]
}

const stageLabels: Record<string, string> = {
  PRIMARY_FENCING: 'AWS Primary Fencing',
  CNPG_PROMOTION: 'On-premise CNPG Promotion',
  POSTGRES_WRITE: 'PostgreSQL 쓰기 검증',
  CLOUDFLARE_DNS: 'Cloudflare DNS 전환',
  EXTERNAL_SERVICE: '외부 서비스 검증',
}

const statusLabels: Record<string, string> = {
  NOT_STARTED: '대기',
  NO_ACTIVE_EXECUTION: '활성 실행 없음',
  INTENT_RECORDED: '실행 준비',
  DISPATCHING: '실행 요청 중',
  RESULT_RECORDED: '결과 기록 · 검증 대기',
  VERIFIED: '검증 완료',
  RECONCILE_REQUIRED: '실행 결과 확인 필요',
  HOLD: '복구 보류',
}

function stageStatus(stage: ExecutionStage): string {
  if (stage.status === 'VERIFIED' && stage.verified !== true) {
    return '검증 상태 불일치'
  }

  return statusLabels[stage.status] ?? stage.status
}

export default function RecoveryExecutionProgress({
  eventId,
}: {
  eventId: string
}) {
  const [data, setData] = useState<ExecutionProgress | null>(null)
  const [error, setError] = useState('')
  const [updatedAt, setUpdatedAt] = useState('')

  useEffect(() => {
    let active = true
    let timer: number | undefined

    const controller = new AbortController()

    async function refresh() {
      try {
        const response = await adminFetch(
          `/api/v1/recovery/${encodeURIComponent(eventId)}/execution`,
          {
            method: 'GET',
            signal: controller.signal,
          },
        )

        if (!response.ok) {
          throw new Error(`복구 단계 조회 실패: HTTP ${response.status}`)
        }

        const result = await response.json() as ExecutionProgress

        if (
          result.event_id !== eventId ||
          !Array.isArray(result.stages) ||
          result.stages.length !== 5 ||
          result.stages.some(
            (stage, index) =>
              stage.stage !== Object.keys(stageLabels)[index] ||
              typeof stage.status !== 'string' ||
              typeof stage.verified !== 'boolean',
          ) ||
          !Array.isArray(result.execution_history) ||
          typeof result.global_lock_owned !== 'boolean' ||
          typeof result.global_lock_active !== 'boolean'
        ) {
          throw new Error('복구 단계 응답이 올바르지 않습니다.')
        }

        if (active) {
          setData(result)
          setError('')
          setUpdatedAt(new Date().toLocaleTimeString('ko-KR'))
        }
      } catch (err: unknown) {
        if (active) {
          setData(null)
          setError(
            err instanceof Error
              ? err.message
              : '복구 단계 조회 실패',
          )
        }
      } finally {
        if (active) {
          timer = window.setTimeout(() => {
            void refresh()
          }, 5000)
        }
      }
    }

    void refresh()

    return () => {
      active = false
      controller.abort()

      if (timer !== undefined) {
        window.clearTimeout(timer)
      }
    }
  }, [eventId])

  return (
    <section className="execution-progress">
      <div className="execution-progress-heading">
        <div>
          <h3>자동 복구 실행 현황</h3>
          <small>실제 Execution Journal 기반 · 읽기 전용</small>
        </div>
        <small>5초마다 갱신</small>
      </div>

      {error ? (
        <p role="alert" className="execution-warning">
          {error}
        </p>
      ) : !data || data.event_id !== eventId ? (
        <p>복구 실행 기록을 조회하는 중입니다.</p>
      ) : (
        <>
          <div className="execution-summary">
            <div>
              <small>복구 상태</small>
              <strong>{data.status}</strong>
            </div>
            <div>
              <small>Global Recovery Lock</small>
              <strong>
                {data.global_lock_owned
                  ? '현재 장애가 보유 중'
                  : data.global_lock_active
                    ? '다른 장애가 보유 중'
                    : '미보유'}
              </strong>
              {data.lock_acquired_at && (
                <small>
                  {new Date(data.lock_acquired_at).toLocaleString('ko-KR')}
                </small>
              )}
            </div>
          </div>

          {data.status === 'HOLD' && (
            <div className="execution-warning">
              <strong>복구 보류 사유</strong>
              <p>{getRecoveryReasonLabel(data.reason)}</p>
              <small>{data.reason}</small>
            </div>
          )}

          <ol className="execution-stages">
            {data.stages.map((stage, index) => (
              <li key={stage.stage}>
                <span
                  className={
                    stage.verified === true &&
                    stage.status === 'VERIFIED'
                      ? 'execution-step execution-verified'
                      : stage.status === 'HOLD' ||
                        stage.status === 'RECONCILE_REQUIRED'
                        ? 'execution-step execution-held'
                        : 'execution-step'
                  }
                >
                  {index + 1}
                </span>

                <div className="execution-stage-info">
                  <strong>
                    {stageLabels[stage.stage] ?? stage.stage}
                  </strong>
                  {stage.recorded_at && (
                    <small>
                      {new Date(stage.recorded_at).toLocaleString('ko-KR')}
                      {' · Revision '}
                      {stage.revision}
                    </small>
                  )}
                </div>

                <span className="execution-stage-status">
                  {stageStatus(stage)}
                </span>
              </li>
            ))}
          </ol>

          <details className="execution-history">
            <summary>
              작업별 최신 실행 기록 ({data.execution_history.length}건)
            </summary>

            {data.execution_history.length === 0 ? (
              <p>기록된 실행 작업이 없습니다.</p>
            ) : (
              data.execution_history.map((entry) => (
                <div
                  className="execution-history-entry"
                  key={entry.operation_id ?? entry.stage}
                >
                  <strong>
                    {stageLabels[entry.stage] ?? entry.stage}
                  </strong>
                  <span>{stageStatus(entry)}</span>
                  <small>Operation: {entry.operation_id}</small>
                  <small>Revision: {entry.revision}</small>

                  {typeof entry.operation_id === 'string' &&
                    entry.operation_id.length > 0 &&
                    entry.revision !== null &&
                    Number.isInteger(entry.revision) &&
                    entry.revision >= 0 && (
                      <RecoveryExecutionDiagnostic
                        key={JSON.stringify([
                          eventId,
                          entry.operation_id,
                          entry.stage,
                          entry.revision,
                        ])}
                        eventId={eventId}
                        operationId={entry.operation_id}
                        stage={entry.stage}
                        revision={entry.revision}
                      />
                    )}
                </div>
              ))
            )}
          </details>

          <small>마지막 조회: {updatedAt}</small>
        </>
      )}
    </section>
  )
}
