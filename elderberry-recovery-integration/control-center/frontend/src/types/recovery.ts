export interface RecoveryEvent {
  event_id: string
  incident_id: string | null
  incident_status: 'OPEN' | 'CLOSED'
  closed_at: string | null
  closed_by: string | null
  close_reason: string | null
  failure_type: string
  source: string
  detected_at: string
  description: string
  status: string
  reason: string
}

export interface RecoveryHistory {
  id: number
  event_id: string
  from_status: string | null
  to_status: string
  reason: string
  created_at: string
}

export interface RecoveryApiError {
  detail?: string
  message?: string
}


export type IncidentReevaluationResult =
  | 'BLOCKED'
  | 'HOLD'
  | 'ELIGIBLE'

export interface IncidentReevaluation {
  id: number
  event_id: string
  actor: string
  result: IncidentReevaluationResult
  reason: string
  created_at: string
}

export interface IncidentReevaluationResponse
  extends IncidentReevaluation {
  incident_id: string
  incident_status: 'OPEN' | 'CLOSED'
  recovery_status: string
}
