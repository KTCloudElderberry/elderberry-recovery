export interface RecoveryNotification {
  id: number
  event_id: string
  notification_type: string
  message: string
  message_ko: string
  delivery_status: string
  attempt_count: number
  created_at: string
  sent_at: string | null
  acknowledged_at: string | null
}

export interface UnacknowledgedCount {
  count: number
}

export interface AcknowledgeNotificationResponse {
  notification_id: number
  acknowledged: boolean
}
