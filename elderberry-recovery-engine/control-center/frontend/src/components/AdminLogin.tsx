import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { LockKeyhole, ShieldCheck } from 'lucide-react'
import { verifyAdminApiKey } from '../api/adminAuth'

type AdminLoginProps = {
  onAuthenticated: (apiKey: string) => void
}

export default function AdminLogin({
  onAuthenticated,
}: AdminLoginProps) {
  const [apiKey, setApiKey] = useState('')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)
  const requestRef = useRef<AbortController | null>(null)

  useEffect(() => {
    return () => requestRef.current?.abort()
  }, [])

  const handleSubmit = async (
    event: FormEvent<HTMLFormElement>,
  ) => {
    event.preventDefault()

    if (requestRef.current) return

    const candidate = apiKey.trim()

    if (!candidate) {
      setError('관리자 API 키를 입력해 주세요.')
      return
    }

    const controller = new AbortController()
    requestRef.current = controller

    setLoading(true)
    setError('')

    const timeout = window.setTimeout(
      () => controller.abort(),
      10000,
    )

    try {
      await verifyAdminApiKey(
        candidate,
        controller.signal,
      )

      if (controller.signal.aborted) return

      setApiKey('')
      onAuthenticated(candidate)
    } catch (err) {
      setError(
        controller.signal.aborted
          ? '인증 요청이 중단되었거나 시간이 초과되었습니다.'
          : err instanceof Error
            ? err.message
            : '관리자 인증에 실패했습니다.',
      )
      setApiKey('')
    } finally {
      window.clearTimeout(timeout)
      requestRef.current = null
      setLoading(false)
    }
  }

  return (
    <main className="admin-login-page">
      <section className="admin-login-card">
        <div className="admin-login-brand">
          <div className="brand-mark">E</div>
          <strong>ELDERBERRY</strong>
          <span>복구 관제 플랫폼</span>
        </div>

        <div className="admin-login-heading">
          <h1>관리자 인증</h1>
          <p>
            관제 시스템에 접근하려면
            관리자 인증이 필요합니다.
          </p>
        </div>

        <form
          className="admin-login-form"
          onSubmit={handleSubmit}
          autoComplete="off"
        >
          <label htmlFor="admin-api-key">
            관리자 API Key
          </label>

          <div className="admin-login-input">
            <LockKeyhole size={18} aria-hidden="true" />
            <input
              id="admin-api-key"
              type="password"
              value={apiKey}
              onChange={(event) =>
                setApiKey(event.target.value)
              }
              placeholder="관리자 API Key를 입력하세요."
              autoComplete="off"
              spellCheck={false}
              disabled={loading}
              required
            />
          </div>

          {error && (
            <div
              className="admin-login-error"
              role="alert"
            >
              {error}
            </div>
          )}

          <button
            type="submit"
            className="control-button control-button-primary"
            disabled={loading || !apiKey.trim()}
          >
            {loading ? '인증 확인 중...' : '인증 및 접속'}
          </button>
        </form>

        <div className="admin-login-security">
          <ShieldCheck size={16} aria-hidden="true" />
          <span>관리자 전용 접근</span>
        </div>
      </section>

      <footer className="admin-login-footer">
        Elderberry Recovery Engine
      </footer>
    </main>
  )
}
