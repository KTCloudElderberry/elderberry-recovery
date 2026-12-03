import type {
  IncidentReevaluation,
  IncidentReevaluationResponse,
} from '../types/recovery'

const API_BASE = '/api/v1/incidents'

async function request<T>(
  url: string,
  method: 'GET' | 'POST',
  adminApiKey: string,
): Promise<T> {
  if (!adminApiKey.trim()) {
    throw new Error('관리자 API 키가 필요합니다.')
  }

  const response = await fetch(url, {
    method,
    headers: {
      Accept: 'application/json',
      'X-Admin-API-Key': adminApiKey,
    },
    cache: 'no-store',
  })

  if (!response.ok) {
    let detail = `HTTP ${response.status}`

    try {
      const body = (await response.json()) as {
        detail?: unknown
      }

      if (typeof body.detail === 'string') {
        detail = body.detail
      }
    } catch {
      // Preserve HTTP status when the response is not JSON.
    }

    throw new Error(`Incident API 요청 실패: ${detail}`)
  }

  return response.json() as Promise<T>
}

export async function getIncidentReevaluations(
  incidentId: string,
  adminApiKey: string,
): Promise<IncidentReevaluation[]> {
  if (!incidentId.trim()) {
    throw new Error('Incident ID가 필요합니다.')
  }

  return request<IncidentReevaluation[]>(
    `${API_BASE}/${encodeURIComponent(incidentId)}/reevaluations`,
    'GET',
    adminApiKey,
  )
}

export async function reevaluateIncident(
  incidentId: string,
  adminApiKey: string,
): Promise<IncidentReevaluationResponse> {
  if (!incidentId.trim()) {
    throw new Error('Incident ID가 필요합니다.')
  }

  return request<IncidentReevaluationResponse>(
    `${API_BASE}/${encodeURIComponent(incidentId)}/reevaluate`,
    'POST',
    adminApiKey,
  )
}
