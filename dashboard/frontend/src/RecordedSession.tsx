import {useEffect, useState} from 'react'
import {CircleAlert, Film, Pause, Play, RotateCcw} from 'lucide-react'
import {elapsed, initialPlayback, parseSession, playbackAction, speeds, type ReplayManifest} from './replay'

export async function readAsset(path: string) {
  const response = await fetch('/evaluation/' + path)
  if (!response.ok) throw Error('Unable to load ' + path)
  return response
}

export function useRecording(enabled: boolean, visible: boolean) {
  const [session, setSession] = useState<ReturnType<typeof parseSession> | null>(null)
  const [error, setError] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const [clock, setClock] = useState(initialPlayback)
  const [wall, setWall] = useState(0)
  useEffect(() => {
    if (!enabled || session) return
    let current = true
    Promise.all([
      readAsset('replay/manifest.json').then(response => response.json() as Promise<ReplayManifest>),
      readAsset('replay/session.jsonl').then(response => response.text()),
    ]).then(([manifest, jsonl]) => {
      if (current) setSession(parseSession(manifest, jsonl))
    }).catch(() => { if (current) setError(true) })
    return () => {current = false}
  }, [enabled, session, attempt])
  const duration = session?.manifest.duration_s ?? 0
  const playhead = elapsed(clock, wall, duration)
  const playing = enabled && visible && clock.playing && playhead < duration
  useEffect(() => {
    if (enabled && visible) return
    setClock(previous => previous.playing
      ? {...previous, anchor: elapsed(previous, performance.now(), duration), playing: false}
      : previous)
  }, [enabled, visible, duration])
  useEffect(() => {
    if (!playing) return
    const timer = window.setInterval(() => setWall(performance.now()), 80)
    return () => window.clearInterval(timer)
  }, [playing])
  const act = (action: Parameters<typeof playbackAction>[1]) => {
    if (!session) return
    const now = performance.now()
    setWall(now)
    setClock(previous => playbackAction(previous, action, now, duration))
  }
  return {session, error, retry: () => {setError(false); setAttempt(n => n + 1)},
    speed: clock.speed, playhead, duration, playing, act}
}

const timecode = (seconds: number) => {
  const count = Math.floor(seconds)
  return `${Math.floor(count / 60).toString().padStart(2, '0')}:${(count % 60).toString().padStart(2, '0')}`
}

export function PlaybackBar({recording}: {recording: ReturnType<typeof useRecording>}) {
  const {session, error, retry, act, playhead, duration, playing, speed} = recording
  return <section className="recording" aria-label="Recording controls">
    <div className="recording-meta"><Film size={17}/><div>
      <strong>Recorded session <span>· Replay mode</span></strong>
      <p>{session ? `${session.manifest.event_count} events · ${session.manifest.vehicles.length} vehicles · ${session.manifest.capture_started_at.slice(0, 10)} UTC · Deployed Condense pipeline processing synthetic telemetry` : 'Deployed Condense pipeline · synthetic telemetry'}</p>
    </div></div>
    {session ? <div className="playback-controls">
      <button type="button" className="play-toggle" aria-label={playing ? 'Pause' : 'Play'} onClick={() => act({type:'toggle'})}>
        {playing ? <Pause size={15}/> : <Play size={15}/>}
      </button>
      <button type="button" aria-label="Restart recording" onClick={() => act({type:'restart'})}><RotateCcw size={15}/></button>
      <label className="timeline"><span className="sr-only">Seek recording</span><input type="range" min={0} max={duration}
        step={1} value={Math.floor(playhead)} aria-valuetext={timecode(playhead)} onChange={e => act({type:'seek', at:Number(e.target.value)})}/></label>
      <output aria-label="Playback time">{timecode(playhead)} <span>/ {timecode(duration)}</span></output>
      <select aria-label="Playback speed" value={speed} onChange={e => act({type:'speed', speed:Number(e.target.value) as typeof speed})}>
        {speeds.map(value => <option key={value} value={value}>{value}×</option>)}
      </select>
    </div> : error ? <div className="recording-message" role="alert"><CircleAlert size={15}/> Recording could not be loaded. <button onClick={retry}>Retry</button></div>
      : <p className="recording-message" role="status">Loading recording…</p>}
  </section>
}
