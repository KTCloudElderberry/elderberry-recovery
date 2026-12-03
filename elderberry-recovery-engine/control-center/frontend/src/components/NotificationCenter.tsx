import { useCallback, useEffect, useState } from 'react'
import {
  acknowledgeNotification,
  getNotifications,
} from '../api/notifications'
import type { RecoveryNotification } from '../types/notifications'

const POLL_INTERVAL = 3000

const MUTATIONS_ENABLED =
  import.meta.env.VITE_NOTIFICATION_ACK_ENABLED === 'true' ||
  import.meta.env.VITE_MUTATIONS_ENABLED === 'true'

function notificationLabel(type: string) {
  const labels: Record<string, { label: string; style: string }> = {
    RECOVERY_HOLD: { label: '복구 보류', style: 'status-warning' },
    RECOVERY_FAILED: { label: '복구 실패', style: 'status-danger' },
  }

  const item = labels[type] ?? {
    label: type,
    style: 'status-neutral',
  }

  return (
    <span className={`status-badge ${item.style}`}>
      <span className="status-dot" aria-hidden="true" />
      {item.label}
    </span>
  )
}

function deliveryLabel(status: string) {
  const labels: Record<string, { label: string; style: string }> = {
    PENDING: { label: '전송 대기', style: 'status-neutral' },
    SENDING: { label: '전송 중', style: 'status-warning' },
    SENT: { label: '전송 완료', style: 'status-success' },
    FAILED: { label: '전송 실패', style: 'status-danger' },
  }

  const item = labels[status] ?? {
    label: status,
    style: 'status-neutral',
  }

  return (
    <span className={`status-badge ${item.style}`}>
      <span className="status-dot" aria-hidden="true" />
      {item.label}
    </span>
  )
}

type NotificationCenterProps = {
  onAcknowledged?: () => void | Promise<void>
}

export default function NotificationCenter({
  onAcknowledged,
}: NotificationCenterProps) {
  const [items, setItems] = useState<RecoveryNotification[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [acknowledgingId, setAcknowledgingId] = useState<number | null>(null)

  const refresh = useCallback(async () => {
    try {
      const result = await getNotifications()
      setItems(result)
      setError('')
    } catch (err) {
      setError(
        err instanceof Error ? err.message : '알림 조회에 실패했습니다.',
      )
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void refresh()
    const timer = window.setInterval(() => {
      void refresh()
    }, POLL_INTERVAL)
    return () => window.clearInterval(timer)
  }, [refresh])

  const handleAcknowledge = async (id: number) => {
    if (!MUTATIONS_ENABLED) {
      return
    }

    setAcknowledgingId(id)
    try {
      await acknowledgeNotification(id)
      await refresh()
      if (onAcknowledged) {
        await onAcknowledged()
      }
    } catch (err) {
      setError(
        err instanceof Error ? err.message : '알림 확인 처리에 실패했습니다.',
      )
    } finally {
      setAcknowledgingId(null)
    }
  }

  return (
    <section className="panel notification-center">
      <div className="panel-header">
        <div>
          <h2>알림 센터</h2>
          <p>복구 보류 및 실패 알림을 확인합니다.</p>
        </div>
        <button
          className="control-button"
          onClick={() => void refresh()}
        >
          새로고침
        </button>
      </div>

      {!MUTATIONS_ENABLED && (
        <div className="notification-readonly-notice" role="status">
          <strong>읽기 전용 환경</strong>
          <p>알림 조회는 가능하지만 확인 처리는 제한됩니다.</p>
        </div>
      )}

      {error && <div role="alert">{error}</div>}
      {loading && <p>알림을 불러오는 중입니다.</p>}

      {!loading && !error && items.length === 0 && (
        <div className="empty-state">등록된 복구 알림이 없습니다.</div>
      )}

      {!loading && items.length > 0 && (
        <div className="table-wrapper">
          <table className="data-table">
            <thead>
              <tr>
                <th>알림 유형</th>
                <th>이벤트 ID</th>
                <th>알림 내용</th>
                <th>알림 생성 시간</th>
                <th>Discord</th>
                <th>확인 상태</th>
                <th>작업</th>
              </tr>
            </thead>
            <tbody>
              {items.map((item) => (
                <tr key={item.id}>
                  <td>{notificationLabel(item.notification_type)}</td>
                  <td className="event-id">{item.event_id.slice(0, 8)}</td>
                  <td>{item.message_ko}</td>
                  <td>
                    {new Date(item.created_at).toLocaleString('ko-KR')}
                  </td>
                  <td>{deliveryLabel(item.delivery_status)}</td>
                  <td>
                    <span className={`status-badge ${
                      item.acknowledged_at
                        ? 'status-success'
                        : 'status-warning'
                    }`}>
                      <span className="status-dot" aria-hidden="true" />
                      {item.acknowledged_at ? '확인 완료' : '미확인'}
                    </span>
                  </td>
                  <td>
                    <button
                      className="control-button"
                      disabled={
                        !MUTATIONS_ENABLED ||
                        Boolean(item.acknowledged_at) ||
                        acknowledgingId !== null
                      }
                      title={
                        !MUTATIONS_ENABLED
                          ? '읽기 전용 환경에서는 확인 처리가 제한됩니다.'
                          : undefined
                      }
                      onClick={() => void handleAcknowledge(item.id)}
                    >
                      {acknowledgingId === item.id ? '처리 중' : '확인'}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}
