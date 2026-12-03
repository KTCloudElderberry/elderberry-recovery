import { useCallback, useEffect, useRef, useState } from 'react'

import { getInfrastructureStatus } from '../api/infrastructure'
import type {
  InfrastructureStatus,
  InfrastructureStatusResponse,
} from '../types/infrastructure'

function statusLabel(status: InfrastructureStatus): string {
  switch (status) {
    case 'READY':
      return '정상'
    case 'NOT_READY':
      return '비정상'
    default:
      return '확인 불가'
  }
}

function InfrastructureStatusBadge({
  status,
}: {
  status: InfrastructureStatus
}) {
  const className =
    status === 'READY'
      ? 'status-success'
      : status === 'NOT_READY'
        ? 'status-warning'
        : 'status-neutral'

  return (
    <span className={`status-badge ${className}`}>
      <span className="status-dot" />
      {statusLabel(status)}
    </span>
  )
}

export default function InfrastructurePage() {
  const [data, setData] = useState<InfrastructureStatusResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [lastSuccessAt, setLastSuccessAt] = useState<string | null>(null)
  const [lastFailureAt, setLastFailureAt] = useState<string | null>(null)

  const requestRef = useRef<AbortController | null>(null)

  const requestStatus = useCallback(async (controller: AbortController) => {
    try {
      const result = await getInfrastructureStatus(controller.signal)

      if (!controller.signal.aborted) {
        setData(result)
        setError(null)
        setLastSuccessAt(new Date().toISOString())
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setData(null)
        setLastFailureAt(new Date().toISOString())
        setError(
          err instanceof Error
            ? err.message
            : '인프라 상태를 조회하지 못했습니다.',
        )
      }
    } finally {
      if (requestRef.current === controller) {
        requestRef.current = null
      }

      if (!controller.signal.aborted) {
        setLoading(false)
      }
    }
  }, [])

  const refresh = useCallback(() => {
    if (requestRef.current) {
      return
    }

    const controller = new AbortController()
    requestRef.current = controller

    setLoading(true)
    setError(null)

    void requestStatus(controller)
  }, [requestStatus])

  useEffect(() => {
    const controller = new AbortController()
    requestRef.current = controller

    getInfrastructureStatus(controller.signal)
      .then((result) => {
        if (!controller.signal.aborted) {
          setData(result)
          setError(null)
          setLastSuccessAt(new Date().toISOString())
        }
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) {
          setData(null)
          setLastFailureAt(new Date().toISOString())
          setError(
            err instanceof Error
              ? err.message
              : '인프라 상태를 조회하지 못했습니다.',
          )
        }
      })
      .finally(() => {
        if (requestRef.current === controller) {
          requestRef.current = null
        }

        if (!controller.signal.aborted) {
          setLoading(false)
        }
      })

    const intervalId = window.setInterval(() => {
      if (document.visibilityState !== 'visible') {
        return
      }

      if (requestRef.current) {
        return
      }

      const nextController = new AbortController()
      requestRef.current = nextController

      void requestStatus(nextController)
    }, 30000)

    return () => {
      window.clearInterval(intervalId)

      requestRef.current?.abort()
      requestRef.current = null
    }
  }, [requestStatus])

  const metrics = data
    ? [
        {
          label: 'K3s 노드',
          status: data.standby.k3s_nodes,
          description: '대기 사이트 Kubernetes 노드 준비 상태',
        },
        {
          label: 'CloudNativePG',
          status: data.standby.cnpg_cluster,
          description: '대기 사이트 PostgreSQL 클러스터 상태',
        },
        {
          label: 'PostgreSQL 복제',
          status: data.standby.replication_health,
          description: '복제 상태 지표 (실제 복구 안전성 보증 아님)',
        },
      ]
    : []

  return (
    <section className="page-section infrastructure-page">
      <div className="page-intro">
        <h2>인프라 현황</h2>
        <p>
          대기 사이트의 인프라 상태를 읽기 전용으로 조회합니다.
        </p>
      </div>

      <div className="infrastructure-toolbar">
        <div>
          <strong>대기 사이트 종합 상태</strong>
          <div className="infrastructure-summary-status">
            {data ? (
              <InfrastructureStatusBadge
                status={data.collection_status}
              />
            ) : (
              <span>조회된 정보 없음</span>
            )}
          </div>
        </div>

        <button
          type="button"
          className="control-button control-button-secondary"
          onClick={() => void refresh()}
          disabled={loading}
        >
          {loading ? '조회 중...' : '↻ 새로고침'}
        </button>
      </div>

      {error && (
        <div className="panel infrastructure-message" role="alert">
          <strong>인프라 상태 조회 실패</strong>
          <p>{error}</p>
        </div>
      )}

      {loading && !data && (
        <div className="panel infrastructure-message" role="status">
          인프라 상태를 조회하고 있습니다.
        </div>
      )}

      <div className="panel infrastructure-footer">
        <strong>마지막 API 조회 기록</strong>
        <p>
          마지막 조회 성공:{' '}
          {lastSuccessAt
            ? new Date(lastSuccessAt).toLocaleString('ko-KR')
            : '기록 없음'}
        </p>
        <p>
          마지막 조회 실패:{' '}
          {lastFailureAt
            ? new Date(lastFailureAt).toLocaleString('ko-KR')
            : '기록 없음'}
        </p>
        <p>
          조회 성공은 API 응답 수신을 의미하며,
          실제 인프라가 정상이라는 뜻은 아닙니다.
        </p>
      </div>

      {data && (
        <>
          <div className="infrastructure-metrics">
            {metrics.map((metric) => (
              <div className="panel infrastructure-metric" key={metric.label}>
                <div className="infrastructure-metric-header">
                  <h3>{metric.label}</h3>
                  <InfrastructureStatusBadge status={metric.status} />
                </div>
                <p>{metric.description}</p>
              </div>
            ))}

            <div className="panel infrastructure-metric">
              <div className="infrastructure-metric-header">
                <h3>복제 지연</h3>
                {data.standby.replication_lag_seconds === null ? (
                  <InfrastructureStatusBadge status="UNKNOWN" />
                ) : (
                  <strong>{data.standby.replication_lag_seconds.toFixed(2)}초</strong>
                )}
              </div>
              <p>Prometheus에서 조회한 복제 지연 시간</p>
            </div>
          </div>

          <div className="panel infrastructure-footer">
            <strong>API 응답 생성 시각</strong>
            <p>
              {new Date(data.collected_at).toLocaleString('ko-KR')}
            </p>
            <p>
              이 화면의 상태는 수집된 지표를 나타내며,
              실제 장애 복구 가능 여부를 보증하지 않습니다.
            </p>
          </div>
        </>
      )}

      <div className="panel infrastructure-message">
        <strong>운영 사이트</strong>
        <p>
          운영 사이트 전용 상태 조회 API가 아직 연결되지 않아
          상태를 확인할 수 없습니다.
        </p>
      </div>
    </section>
  )
}
