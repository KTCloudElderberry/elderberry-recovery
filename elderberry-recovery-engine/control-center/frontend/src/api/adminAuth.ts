let adminApiKey: string | null = null
let authGeneration = 0

export const ADMIN_AUTH_INVALIDATED_EVENT =
  'elderberry:admin-auth-invalidated'

export function setAdminApiKey(value: string): void {
  if (!value.trim()) {
    throw new Error('관리자 API 키가 필요합니다.')
  }

  adminApiKey = value.trim()
  authGeneration += 1
}

export function clearAdminApiKey(): void {
  adminApiKey = null
  authGeneration += 1
}

export function hasAdminApiKey(): boolean {
  return adminApiKey !== null
}

export async function adminFetch(
  path: string,
  options: RequestInit = {},
): Promise<Response> {
  if (!adminApiKey) {
    throw new Error('관리자 인증이 필요합니다.')
  }

  const url = new URL(path, window.location.origin)

  if (
    !path.startsWith('/api/v1/') ||
    url.origin !== window.location.origin ||
    !url.pathname.startsWith('/api/v1/')
  ) {
    throw new Error('허용되지 않은 API 요청 경로입니다.')
  }

  const method = (options.method ?? 'GET').toUpperCase()

  const notificationAckAllowed =
    import.meta.env.VITE_NOTIFICATION_ACK_ENABLED === 'true' &&
    method === 'POST' &&
    /^\/api\/v1\/notifications\/[1-9][0-9]*\/acknowledge$/.test(path) &&
    path === url.pathname &&
    url.search === '' &&
    url.hash === ''

  if (
    method !== 'GET' &&
    method !== 'HEAD' &&
    import.meta.env.VITE_MUTATIONS_ENABLED !== 'true' &&
    !notificationAckAllowed
  ) {
    throw new Error(
      '현재 환경은 읽기 전용입니다. 데이터 변경 요청이 제한됩니다.',
    )
  }

  const requestGeneration = authGeneration
  const headers = new Headers(options.headers)
  headers.set('Accept', 'application/json')
  headers.set('X-Admin-API-Key', adminApiKey)

  const response = await fetch(url, {
    ...options,
    headers,
    cache: 'no-store',
    redirect: 'error',
  })

  if (
    response.status === 401 &&
    requestGeneration === authGeneration &&
    adminApiKey !== null
  ) {
    clearAdminApiKey()

    window.dispatchEvent(
      new Event(ADMIN_AUTH_INVALIDATED_EVENT),
    )
  }

  return response
}

export async function verifyAdminApiKey(
  candidate: string,
  signal?: AbortSignal,
): Promise<void> {
  if (!candidate.trim()) {
    throw new Error('관리자 API 키를 입력해 주세요.')
  }

  const response = await fetch(
    '/api/v1/notifications/unacknowledged-count',
    {
      method: 'GET',
      headers: {
        Accept: 'application/json',
        'X-Admin-API-Key': candidate.trim(),
      },
      cache: 'no-store',
      redirect: 'error',
      signal,
    },
  )

  if (response.status === 401) {
    throw new Error('관리자 API 키가 올바르지 않습니다.')
  }

  if (response.status === 503) {
    throw new Error('관리자 인증 설정을 확인해 주세요.')
  }

  if (!response.ok) {
    throw new Error(`관리자 인증 실패: HTTP ${response.status}`)
  }

  const result = await response.json() as { count?: unknown }

  if (
    typeof result.count !== 'number' ||
    !Number.isInteger(result.count) ||
    result.count < 0
  ) {
    throw new Error('관리자 인증 응답이 올바르지 않습니다.')
  }
}
