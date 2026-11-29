import type {Evaluation, EvaluationRow, FusionEvent, Position, RecordItem, Snapshot} from './types.ts'
import {positionSources} from './types.ts'

export type ReplayRow = {
  elapsed_s: number; fusion: FusionEvent; raw_gps: Position | null; physics_position: Position | null
  ground_truth: Position | null; injected_anomaly: string | null
}
export type ReplayManifest = {
  format_version: number; start_event_epoch: number; event_count: number; duration_s: number
  vehicles: string[]; capture_started_at: string; source: string
}
export type Session = {manifest: ReplayManifest; rows: ReplayRow[]}

export const speeds = [0.5, 1, 2, 5, 10] as const
export type Playback = {anchor: number; since: number; speed: typeof speeds[number]; playing: boolean}
export const initialPlayback: Playback = {anchor: 0, since: 0, speed: 1, playing: false}

export function elapsed(clock: Playback, wall: number, duration: number) {
  const advance = clock.playing ? Math.max(0, wall - clock.since) * clock.speed / 1000 : 0
  return Math.min(duration, clock.anchor + advance)
}

type Action = {type: 'toggle' | 'restart'} | {type: 'seek'; at: number} | {type: 'speed'; speed: Playback['speed']}
export function playbackAction(clock: Playback, action: Action, wall: number, duration: number): Playback {
  const at = elapsed(clock, wall, duration)
  const playing = clock.playing && at < duration
  switch (action.type) {
    case 'toggle': return {...clock, anchor: at === duration ? 0 : at, since: wall, playing: !playing}
    case 'restart': return {...clock, anchor: 0, since: wall, playing}
    case 'seek': {
      const anchor = Math.max(0, Math.min(duration, action.at))
      return {...clock, anchor, since: wall, playing: playing && anchor < duration}
    }
    case 'speed': return {anchor: at, since: wall, playing, speed: action.speed}
  }
}

export function parseSession(manifest: ReplayManifest, jsonl: string): Session {
  const rows: ReplayRow[] = jsonl.trim().split('\n').map(line => JSON.parse(line))
  const ids = new Set<string>()
  let previous = -1
  for (const row of rows) {
    if (!Number.isFinite(row.elapsed_s) || row.elapsed_s < 0 || row.elapsed_s < previous ||
        row.fusion.timestamp !== manifest.start_event_epoch + row.elapsed_s || ids.has(row.fusion.eventId)) {
      throw Error('Recording contains invalid timing or event identity')
    }
    previous = row.elapsed_s
    ids.add(row.fusion.eventId)
  }
  if (manifest.format_version !== 1 || rows.length !== manifest.event_count || previous !== manifest.duration_s) {
    throw Error('Recording and manifest do not match')
  }
  return {manifest, rows}
}

export function replayPrefix(rows: ReplayRow[], playhead: number) {
  let start = 0, end = rows.length
  while (start < end) {
    const mid = (start + end) >>> 1
    if (rows[mid].elapsed_s <= playhead) start = mid + 1
    else end = mid
  }
  return start
}

export function replayFrame(session: Session, end: number, now: number) {
  const all: RecordItem[] = []
  const latest = new Map<string, RecordItem>()
  const alerts: RecordItem[] = []
  let lastMessage: number | null = null
  for (const {fusion, raw_gps} of session.rows.slice(0, end)) {
    const record = {event: fusion, received_at: fusion.timestamp, recordedGps: raw_gps}
    all.push(record)
    latest.delete(fusion.vehicleId)
    latest.set(fusion.vehicleId, record)
    lastMessage = fusion.timestamp
    if (fusion.is_anomaly || ['untrusted', 'unavailable'].includes(fusion.integrity_status)) alerts.push(record)
  }
  const vehicles = [...latest.values()]
  const staleSeconds = 30
  const active = vehicles.filter(row => now - row.received_at <= staleSeconds).map(row => row.event)
  const mean = (values: (number | null)[]) => {
    const known = values.filter(v => v !== null)
    return known.length ? known.reduce((a, b) => a + b, 0) / known.length : null
  }
  const snapshot: Snapshot = {vehicles, alerts: alerts.reverse().slice(0, 100), metrics: {
    active_vehicles: active.length, average_trust: mean(active.map(e => e.gps_trust_score)),
    suspicious: active.filter(e => e.integrity_status === 'suspicious').length,
    untrusted: active.filter(e => e.integrity_status === 'untrusted').length,
    active_anomalies: active.filter(e => e.is_anomaly).length,
    coverage: mean(active.map(e => e.selected_position ? 1 : 0)),
    join_latency_ms: mean(active.map(e => e.join_wait_ms)), last_message_at: lastMessage,
    stale_seconds: staleSeconds, kafka_connected: false, kafka_error: null, evaluation_enabled: true,
  }}
  return {snapshot, all}
}

export function reportedGps({event, recordedGps}: RecordItem): Position | null {
  if (recordedGps !== undefined) return recordedGps
  const gps = event.gps_position
  return gps?.available ? gps : null
}

export function trajectory(positions: (Position | null)[]): [number, number][][] {
  const lines: [number, number][][] = []
  let line: [number, number][] = []
  for (const pos of [...positions, null]) {
    if (pos && Number.isFinite(pos.lat) && Number.isFinite(pos.lon)) line.push([pos.lon, pos.lat])
    else {
      if (line.length > 1) lines.push(line)
      line = []
    }
  }
  return lines
}

function distance(a: Position | null, b: Position) {
  if (!a) return null
  const rad = Math.PI / 180
  const h = Math.sin((b.lat-a.lat)*rad/2) ** 2 + Math.cos(a.lat*rad) * Math.cos(b.lat*rad) *
    Math.sin((b.lon-a.lon)*rad/2) ** 2
  return 12742017.6 * Math.asin(Math.sqrt(Math.min(1, Math.max(0, h))))
}

export function replayEvaluation(rows: ReplayRow[], vehicle: string | null): Evaluation {
  const matches = rows.flatMap((row): EvaluationRow[] => {
    const {fusion, ground_truth: truth, injected_anomaly: type} = row
    // Phase 8 validated truth identity and timestamp before embedding it on this event row.
    if (!truth || type == null || (vehicle && vehicle !== fusion.vehicleId)) return []
    return [{eventId: fusion.eventId, vehicleId: fusion.vehicleId, timestamp: fusion.timestamp, truth,
      anomaly: {type, active: type !== 'normal'}, detected: fusion.is_anomaly,
      errors: {raw: distance(row.raw_gps, truth), physics: distance(row.physics_position, truth),
        fusion: distance(fusion.selected_position, truth)}}]
  })
  const common = matches.filter(row => positionSources.every(key => row.errors[key] !== null))
  const aggregate = (readings: EvaluationRow[]) => Object.fromEntries(positionSources.map(key => {
    const errors = readings.map(row => row.errors[key]).filter(error => error !== null)
    return [key, {count: errors.length, coverage: readings.length ? errors.length / readings.length : null,
      rmse_m: errors.length ? Math.sqrt(errors.reduce((sum, value) => sum + value ** 2, 0) / errors.length) : null}]
  })) as Evaluation['individual']
  const rowsById = new Map(rows.map(row => [row.fusion.eventId, row]))
  const scored = matches.filter(row => rowsById.get(row.eventId)?.fusion.integrity_status !== 'unknown')
  const tp = scored.filter(row => row.detected && row.anomaly.active).length
  const fp = scored.filter(row => row.detected && !row.anomaly.active).length
  const fn = scored.filter(row => !row.detected && row.anomaly.active).length
  return {rows: matches, count: matches.length, common_count: common.length,
    individual: aggregate(matches), common: aggregate(common),
    precision: tp+fp ? tp/(tp+fp) : null, recall: tp+fn ? tp/(tp+fn) : null,
    f1: 2*tp+fp+fn ? 2*tp/(2*tp+fp+fn) : null}
}
