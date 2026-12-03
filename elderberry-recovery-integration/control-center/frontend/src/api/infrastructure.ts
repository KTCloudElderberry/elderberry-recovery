import type { InfrastructureStatusResponse } from '../types/infrastructure'

const API_BASE = '/api/v1/infrastructure'

export async function getInfrastructureStatus(
  signal?: AbortSignal,
): Promise<InfrastructureStatusResponse> {
  const response = await fetch(`${API_BASE}/status`, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
    },
    signal,
  })

  if (!response.ok) {
    throw new Error(`인프라 상태 조회 실패: HTTP ${response.status}`)
  }

  return response.json() as Promise<InfrastructureStatusResponse>
}
