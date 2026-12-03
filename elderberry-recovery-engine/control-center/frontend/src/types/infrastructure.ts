export type InfrastructureStatus = 'READY' | 'NOT_READY' | 'UNKNOWN'

export interface StandbyInfrastructureStatus {
  k3s_nodes: InfrastructureStatus
  cnpg_cluster: InfrastructureStatus
  replication_health: InfrastructureStatus
  replication_lag_seconds: number | null
}

export interface InfrastructureStatusResponse {
  collection_status: InfrastructureStatus
  standby: StandbyInfrastructureStatus
  collected_at: string
}
