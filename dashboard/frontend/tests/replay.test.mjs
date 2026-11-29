import {test} from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {
  elapsed, initialPlayback, parseSession, playbackAction, replayEvaluation,
  replayFrame, replayPrefix, reportedGps, trajectory,
} from '../src/replay.ts'

const asset = path => readFileSync(new URL('../../../evaluation/' + path, import.meta.url), 'utf8')
const manifest = JSON.parse(asset('replay/manifest.json'))
const session = parseSession(manifest, asset('replay/session.jsonl'))
const duration = manifest.duration_s
const visible = at => replayFrame(session, replayPrefix(session.rows, at), manifest.start_event_epoch + at)

test('play, pause and resume keep elapsed recorded time on a monotonic clock', () => {
  const playing = playbackAction(initialPlayback, {type:'toggle'}, 1000, duration)
  assert.equal(elapsed(playing, 1450, duration), 0.45)
  const paused = playbackAction(playing, {type:'toggle'}, 2750, duration)
  assert.equal(elapsed(paused, 10000, duration), 1.75)
  const resumed = playbackAction(paused, {type:'toggle'}, 10000, duration)
  assert.equal(elapsed(resumed, 11250, duration), 3)
})

test('playback speed changes are continuous and the range is clamped', () => {
  let clock = playbackAction(initialPlayback, {type:'toggle'}, 0, duration)
  for (const speed of [0.5, 1, 2, 5, 10]) {
    const before = elapsed(clock, clock.since + 500, duration)
    clock = playbackAction(clock, {type:'speed', speed}, clock.since + 500, duration)
    assert.equal(elapsed(clock, clock.since, duration), before)
    assert.equal(elapsed(clock, clock.since + 2000, duration), before + speed*2)
  }
  assert.equal(elapsed(clock, clock.since + 100000, duration), duration)
  assert.equal(playbackAction(clock, {type:'seek', at:1000}, 10000, duration).anchor, duration)
  assert.equal(playbackAction(clock, {type:'restart'}, 10000, duration).anchor, 0)
})

test('seeks rebuild latest vehicle states, history and alerts from the exact prefix', () => {
  let clock = initialPlayback
  for (const at of [0, 370, 85, duration, 0]) {
    clock = playbackAction(clock, {type:'seek', at}, 1000, duration)
    const position = elapsed(clock, 90000, duration)
    const {all, snapshot} = visible(position)
    const expected = session.rows.filter(row => row.elapsed_s <= at)
    assert.deepEqual(all.map(row => row.event.eventId), expected.map(row => row.fusion.eventId))
    for (const {event} of snapshot.vehicles) {
      assert.equal(event, expected.findLast(row => row.fusion.vehicleId === event.vehicleId).fusion)
    }
    assert.ok(snapshot.alerts.every(({event}) => expected.some(row => row.fusion === event)))
    assert.equal(snapshot.metrics.last_message_at, expected.at(-1).fusion.timestamp)
  }
  assert.equal(visible(duration).all.length, 600)
})

test('ties stay in recording order and manifest or timestamp mismatches fail loading', () => {
  const rows = [{...session.rows[0]}, {...session.rows[0], fusion:{...session.rows[0].fusion,eventId:'another'}}, {...session.rows[1]}]
  const small = {...manifest, event_count:rows.length, duration_s:rows[2].elapsed_s}
  const jsonl = rows.map(row => JSON.stringify(row)).join('\n')
  assert.deepEqual(parseSession(small, jsonl).rows, rows)
  assert.equal(replayPrefix(rows, rows[0].elapsed_s), 2)
  assert.throws(() => parseSession({...small,event_count:0},jsonl), /manifest/)
  assert.throws(() => parseSession(small, jsonl.replace('"elapsed_s":0','"elapsed_s":90')), /timing/)
})

test('map trajectories are longitude-first and terminate at withheld or missing positions', () => {
  const fragment = [{lat:1,lon:2},{lat:3,lon:4},null,{lat:5,lon:6},{lat:7,lon:8}]
  assert.deepEqual(trajectory(fragment), [[[2,1],[4,3]],[[6,5],[8,7]]])
  const withheld = visible(duration).all.find(row => row.event.selected_position === null && row.recordedGps)
  assert.equal(withheld.event.selected_position, null)
  assert.equal(reportedGps(withheld), withheld.recordedGps)
  assert.equal(visible(duration).all.filter(row => row.event.selected_position === null).length, manifest.withheld)
})

test('evaluation joins embedded truth by the replay event and preserves unavailable errors', () => {
  const rows = session.rows.slice(0, replayPrefix(session.rows, 300))
  const vehicle = manifest.vehicles[0]
  const {rows: matches, count, common_count, common, individual} = replayEvaluation(rows, vehicle)
  const expected = rows.filter(row => row.fusion.vehicleId === vehicle && row.ground_truth && row.injected_anomaly)
  assert.deepEqual(matches.map(row => row.eventId), expected.map(row => row.fusion.eventId))
  assert.equal(count, expected.length)
  assert.equal(matches.find(row => row.anomaly.type === 'dropout').errors.raw, null)
  assert.ok(matches.some(r => r.errors.fusion === null))
  assert.equal(common.raw.count, common_count)
  assert.equal(common.physics.count, common_count)
  assert.equal(common.fusion.count, common_count)
  assert.equal(individual.fusion.coverage, matches.filter(r => r.errors.fusion !== null).length / count)
  assert.equal(replayEvaluation([{...rows[0], ground_truth:null}], null).count, 0)
})
