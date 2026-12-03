import { adminFetch } from './adminAuth'
import type {
  RecoveryNotification,
  UnacknowledgedCount,
  AcknowledgeNotificationResponse,
} from '../types/notifications'

const API_BASE = '/api/v1/notifications'

async function request<T>(
  url: string,
  method: 'GET' | 'POST' = 'GET',
): Promise<T> {
  const response = await adminFetch(url, {
    method,
    headers: {
      Accept: 'application/json',
    },
  })

  if (!response.ok) {
    throw new Error(
      `알림 API 요청 실패: HTTP ${response.status}`,
    )
  }

  return response.json() as Promise<T>
}

export async function getNotifications(
  limit = 50,
): Promise<RecoveryNotification[]> {
  return request<RecoveryNotification[]>(
    `${API_BASE}?limit=${encodeURIComponent(limit)}`,
  )
}

export async function getUnacknowledgedCount(): Promise<number> {
  const result = await request<UnacknowledgedCount>(
    `${API_BASE}/unacknowledged-count`,
  )
  return result.count
}

export async function acknowledgeNotification(
  notificationId: number,
): Promise<AcknowledgeNotificationResponse> {
  return request<AcknowledgeNotificationResponse>(
    `${API_BASE}/${encodeURIComponent(notificationId)}/acknowledge`,
    'POST',
  )
}
