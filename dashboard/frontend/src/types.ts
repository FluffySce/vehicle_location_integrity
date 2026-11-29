export type Position = {lat: number; lon: number}
export type FusionEvent = {
  eventId: string; vehicleId: string; timestamp: number
  gps_position: (Position & {available: boolean}) | {lat: null; lon: null; available: false} | null
  selected_position: Position | null
  position_source: string; position_uncertainty_m: number | null; localization_confidence: string
  gps_trust_score: number | null; fused_anomaly_score: number | null; integrity_status: string
  is_anomaly: boolean; fusion_mode: string; join_status: string; join_wait_ms: number
  evidence: {
    physics_anomaly_score: number | null; physics_predicted_position: Position | null
    physics_gps_accepted: boolean | null; physics_localization_mode: string | null
    physics_recovery_status: string | null; physics_position_confidence: string | null
    physics_position_uncertainty_m: number | null; physics_gps_residual_m: number | null
    physics_rejection_reasons: string[] | null; isolation_forest_score: number | null
    autoencoder_score: number | null; ml_anomaly_score: number | null
    ml_model_ready: boolean | null; ml_anomaly_reasons: string[] | null
  }
  reasons: {code: string; message: string}[]
}
export type RecordItem = {event: FusionEvent; received_at: number; recordedGps?: Position | null}
export type Metrics = {
  active_vehicles: number; average_trust: number | null; suspicious: number; untrusted: number
  active_anomalies: number; coverage: number | null; join_latency_ms: number | null
  last_message_at: number | null; kafka_connected: boolean; kafka_error: string | null
  stale_seconds: number; evaluation_enabled: boolean
}
export type Snapshot = {vehicles: RecordItem[]; metrics: Metrics; alerts: RecordItem[]}
export const positionSources = ['raw', 'physics', 'fusion'] as const
export type PositionSource = typeof positionSources[number]
export type EvaluationRow = {
  eventId: string; vehicleId: string; timestamp: number; truth: Position
  anomaly: {type: string; active: boolean}
  errors: Record<PositionSource, number | null>
  detected: boolean
}
export type Evaluation = {
  rows: EvaluationRow[]; count: number; common_count: number
  individual: Record<PositionSource, {count: number; coverage: number | null; rmse_m: number | null}>
  common: Evaluation['individual']
  precision: number | null; recall: number | null; f1: number | null
}
