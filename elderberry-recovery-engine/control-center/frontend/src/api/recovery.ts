import { adminFetch } from './adminAuth'
import type {
  RecoveryEvent,
  RecoveryHistory,
} from '../types/recovery'

const API_BASE = '/api/v1/recovery'

async function request<T>(url: string): Promise<T> {
  const response = await adminFetch(url, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
    },
  })

  if (!response.ok) {
    throw new Error(
      `API 요청 실패: HTTP ${response.status}`,
    )
  }

  return response.json() as Promise<T>
}

export async function getRecoveryEvents(): Promise<RecoveryEvent[]> {
  return request<RecoveryEvent[]>(`${API_BASE}/events`)
}

export async function getRecoveryEvent(
  eventId: string,
): Promise<RecoveryEvent> {
  return request<RecoveryEvent>(
    `${API_BASE}/${encodeURIComponent(eventId)}`,
  )
}

export async function getRecoveryHistory(
  eventId: string,
): Promise<RecoveryHistory[]> {
  return request<RecoveryHistory[]>(
    `${API_BASE}/${encodeURIComponent(eventId)}/history`,
  )
}
