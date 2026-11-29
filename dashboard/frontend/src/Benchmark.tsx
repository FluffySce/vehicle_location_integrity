import {useEffect, useState} from 'react'
import {BarChart3} from 'lucide-react'
import {readAsset} from './RecordedSession'

type Stats = {n:number; rmse:number|null; median:number|null; p95:number|null}
type Detector = {
  precision:number|null; recall:number|null; f1:number|null; fpr:number|null
  categories: Record<string, {flagged:number; events:number; episodes:number; episodes_detected:number}>
}
type PositionStats = Stats & {coverage:number|null}
type BenchmarkMetrics = {
  aligned:number; detector_cohort:number; excluded_from_direct_comparison:number
  observed_event_span_s:number; missing_evidence:{ml_warmup:number; fusion_unknown:number}
  detection:Record<string,Detector>
  localization:{overall:{events:number;common_events:number;independent:Record<string,PositionStats>;common:Record<string,PositionStats>}}
  recovery:{completed:number; completed_duration_s:Stats; resolved_success_rate:number|null; stale:number;
    provisional:number; physics_records:number; left_censored_reanchors:number; open_at_end:number}
  fusion:{records:number; join_success_rate:number|null; withheld:number; matched_join_ms:Stats; modes:Record<string,number>}
}
const pct = (n: number | null) => n == null ? '—' : (n*100).toFixed(1) + '%'
const number = (n: number | null, digits = 2) => n == null ? '—' : n.toFixed(digits)
const count = (n: number) => n.toLocaleString('en-US')
const names: Record<string,string> = {normal:'Normal (false alarms)', drift:'Gradual drift',
  spoof:'Spoofing', freeze:'Freeze', excessive_noise:'Excessive noise', dropout:'GPS dropout'}
const figures = [
  ['01_detector_comparison','Detector precision, recall and F1'], ['02_per_anomaly','Detection by anomaly'],
  ['03_confusion_matrices','Confusion matrices'], ['04_error_distributions','Localization error distributions'],
  ['05_rmse_and_coverage','RMSE and coverage'], ['06_common_localization','Common observations'],
  ['07_recovery_duration','Physics recovery duration'], ['08_fusion_join_latency','Fusion join wait'],
  ['09_trust_timeline','GPS trust and scores over time'], ['10_vehicle_trajectories','Representative trajectory'],
]
export function Benchmark() {
  const [data, setData] = useState<BenchmarkMetrics | null>(null)
  const [error, setError] = useState(false)
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    let active = true
    readAsset('metrics.json').then(response => response.json()).then(metrics => {
      if (active) setData(metrics)
    }).catch(() => {if (active) setError(true)})
    return () => {active = false}
  }, [attempt])
  if (!data) return <section className="panel empty" aria-label="Benchmark results">
    {error ? <span role="alert">Benchmark could not be loaded. <button onClick={() => {setError(false);setAttempt(n=>n+1)}}>Retry</button></span>
      : <span role="status">Loading experimental results…</span>}
  </section>
  const methods = Object.entries(data.detection)
  const location = data.localization.overall
  const recovery = data.recovery
  const fusion = data.fusion
  return <div className="benchmark">
    <section className="benchmark-summary">
      <BarChart3 size={20}/><div><strong>Phase 8 · Full live-capture benchmark</strong>
      <p>{count(data.aligned)} matched events · {data.observed_event_span_s / 60} minutes · separately measured from the shorter replay session.</p></div>
    </section>
    <div className="benchmark-grid">
      <section className="panel">
        <div className="panelhead"><h2>Detection performance</h2><span>{count(data.detector_cohort)} comparable events</span></div>
        <div className="table-scroll" tabIndex={0} aria-label="Detection performance table">
          <table><thead><tr><th>Detector</th><th>Precision</th><th>Recall</th><th>F1</th><th>False-positive rate</th></tr></thead>
          <tbody>{methods.map(([name, row]) => <tr key={name}><th scope="row">{name}</th>
            <td>{pct(row.precision)}</td><td>{pct(row.recall)}</td><td>{pct(row.f1)}</td><td>{pct(row.fpr)}</td></tr>)}</tbody></table>
        </div>
        <p className="hint">{count(data.missing_evidence.fusion_unknown)} unknown Fusion classifications were excluded, including {data.missing_evidence.ml_warmup} ML warm-up events.</p>
      </section>
      <section className="panel">
        <div className="panelhead"><h2>Localization error and coverage</h2><span>{count(location.events)} ground-truth matches</span></div>
        <div className="table-scroll" tabIndex={0} aria-label="Localization error and coverage table">
          <table><thead><tr><th>Position</th><th>Coverage</th><th>RMSE (m)</th><th>Common RMSE (m)</th></tr></thead>
          <tbody>{Object.entries(location.independent).map(([name, row]) => <tr key={name}><th scope="row">{name}</th>
            <td>{pct(row.coverage)}</td><td>{number(row.rmse)}</td><td>{number(location.common[name].rmse)}</td></tr>)}</tbody></table>
        </div>
        <p className="hint">Fusion withheld {count(fusion.withheld)} positions. Independent RMSE only measures positions each method returned. Common RMSE uses the same {count(location.common_events)} observations for all three methods.</p>
      </section>
    </div>
    <section className="panel">
      <div className="panelhead"><h2>Per-anomaly detection</h2><span>Reading-level rates</span></div>
      <div className="table-scroll" tabIndex={0} aria-label="Per-anomaly detection table">
        <table><thead><tr><th>Category</th><th>Events</th>{methods.map(([name])=><th key={name}>{name}</th>)}</tr></thead>
        <tbody>{Object.entries(names).map(([key, label]) => <tr key={key}><th scope="row">{label}</th><td>{methods[0][1].categories[key].events}</td>
          {methods.map(([name,row]) => { const {flagged, events} = row.categories[key]; return <td key={name}>{pct(events ? flagged/events : null)}</td> })}</tr>)}</tbody></table>
      </div>
    </section>
    <div className="benchmark-grid">
      <section className="panel"><div className="panelhead"><h2>Physics recovery</h2></div><dl className="benchmark-details">
        <div><dt>Resolved attempts reanchored</dt><dd>{count(recovery.completed)} · {pct(recovery.resolved_success_rate)}</dd></div>
        <div><dt>Median / p95 duration</dt><dd>{number(recovery.completed_duration_s.median,0)} s / {number(recovery.completed_duration_s.p95,1)} s</dd></div>
        <div><dt>Stale / provisional outputs</dt><dd>{pct(recovery.stale/recovery.physics_records)} / {pct(recovery.provisional/recovery.physics_records)}</dd></div>
        <div><dt>Left-censored / open at end</dt><dd>{recovery.left_censored_reanchors} / {recovery.open_at_end}</dd></div>
      </dl></section>
      <section className="panel"><div className="panelhead"><h2>Fusion synchronization</h2></div><dl className="benchmark-details">
        <div><dt>Matched joins</dt><dd>{pct(fusion.join_success_rate)} of {count(fusion.records)}</dd></div>
        <div><dt>Combined / Physics only / ML only</dt><dd>{count(fusion.modes.combined ?? 0)} / {fusion.modes.physics_only ?? 0} / {fusion.modes.ml_only ?? 0}</dd></div>
        <div><dt>Median / p95 internal join wait</dt><dd>{number(fusion.matched_join_ms.median,3)} / {number(fusion.matched_join_ms.p95,3)} ms</dd></div>
        <div><dt>End-to-end latency</dt><dd>Unmeasured</dd></div>
      </dl></section>
    </div>
    <section className="panel methodology"><div className="panelhead"><h2>Methodology and limitations</h2></div>
      <p>Six Kafka streams were captured from the deployed Condense pipeline and matched by event, vehicle and timestamp. Detection used the existing thresholds and simulation labels. Localization error is geodesic distance from simulated ground truth.</p>
      <p>The trajectories, sensor observations and injected faults are synthetic. The retained half-hour covers five vehicles and contains no observed startup or degraded join events. Clock alignment was unverified, so join timing measures only synchronization inside Fusion.</p>
    </section>
    <section className="panel">
      <div className="panelhead"><h2>Experimental figures</h2><span>Full benchmark · SVG and PNG</span></div>
      <div className="benchmark-figures">{figures.map(([file,title])=><figure key={file}>
        <a href={`/evaluation/figures/${file}.svg`} target="_blank" rel="noreferrer"><img src={`/evaluation/figures/${file}.svg`} alt={title} loading="lazy"/></a>
        <figcaption>{title} <a href={`/evaluation/figures/${file}.png`} download>PNG</a></figcaption>
      </figure>)}</div>
    </section>
  </div>
}
