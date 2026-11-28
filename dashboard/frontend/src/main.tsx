import React, {useEffect,useMemo,useRef,useState} from 'react'
import {createRoot} from 'react-dom/client'
import maplibregl from 'maplibre-gl'
import 'maplibre-gl/dist/maplibre-gl.css'
import {Area,AreaChart,CartesianGrid,ResponsiveContainer,Tooltip,XAxis,YAxis} from 'recharts'
import {Activity,ArrowUpRight,Compass,Crosshair,Layers,Radio,Shield,SlidersHorizontal} from 'lucide-react'
import './style.css'

type Position={lat:number;lon:number}
type Event={eventId:string;vehicleId:string;timestamp:number;gps_position:(Position&{available:boolean})|null;selected_position:Position|null;position_source:string;position_uncertainty_m:number|null;localization_confidence:string;gps_trust_score:number|null;fused_anomaly_score:number|null;integrity_status:string;is_anomaly:boolean;fusion_mode:string;join_status:string;join_wait_ms:number;evidence:Record<string,any>;reasons:{code:string;message:string}[]}
type RecordItem={event:Event;received_at:number}
type Metrics={active_vehicles:number;average_trust:number|null;suspicious:number;untrusted:number;active_anomalies:number;coverage:number|null;join_latency_ms:number|null;last_message_at:number|null;kafka_connected:boolean;kafka_error:string|null;stale_seconds:number;evaluation_enabled:boolean}
type Snapshot={vehicles:RecordItem[];metrics:Metrics;alerts:RecordItem[]}
const fmt=(v:number|null|undefined,d=2)=>v==null||!Number.isFinite(v)?'—':v.toFixed(d)
const label=(v:any)=>v===null||v===undefined?'—':typeof v==='boolean'?(v?'Yes':'No'):String(v).replaceAll('_',' ')
const clock=(t:number)=>new Date(t*1000).toLocaleTimeString([],{hour:'2-digit',minute:'2-digit',second:'2-digit'})
const color=(s:string)=>s==='trusted'?'#c5f465':s==='suspicious'?'#f5bd61':s==='untrusted'||s==='unavailable'?'#ff6f79':'#9b99a7'

function MapView({vehicles,history,selected,follow,predicted,truth,onSelect,onFit}:{vehicles:RecordItem[];history:RecordItem[];selected:string|null;follow:boolean;predicted:boolean;truth:any[];onSelect:(id:string)=>void;onFit:()=>void}) {
 const node=useRef<HTMLDivElement>(null), map=useRef<maplibregl.Map|null>(null)
 const latestData=useRef<GeoJSON.FeatureCollection>({type:'FeatureCollection',features:[]})
 const [ready,setReady]=useState(false)
 const [mapError,setMapError]=useState(false)
 const didFit=useRef(false)
 const choose=useRef(onSelect)
 choose.current=onSelect
 const data=useMemo(()=>{
  const features:any[]=[]
  const add=(coords:number[][],kind:string)=>{if(coords.length>1)features.push({type:'Feature',properties:{kind},geometry:{type:'LineString',coordinates:coords}})}
  const paths:{[k:string]:number[][]}={gps:[],selected:[],predicted:[],truth:[]}
  const flush=(kind:string)=>{add(paths[kind],kind);paths[kind]=[]}
  const sorted=[...history].sort((a,b)=>a.event.timestamp-b.event.timestamp)
  for(const {event:e} of sorted){
   const raw=e.gps_position?.available?e.gps_position:null
   for(const [kind,pos] of Object.entries({gps:raw,selected:e.selected_position,predicted:predicted?e.evidence.physics_predicted_position:null})){
    if(pos&&Number.isFinite(pos.lat)&&Number.isFinite(pos.lon))paths[kind].push([pos.lon,pos.lat]);else flush(kind)
   }
   if(raw && (e.integrity_status==='suspicious'||e.integrity_status==='untrusted'))features.push({type:'Feature',properties:{kind:'suspicious'},geometry:{type:'Point',coordinates:[raw.lon,raw.lat]}})
  }
  for(const row of [...truth].sort((a,b)=>a.timestamp-b.timestamp)){if(row.truth)paths.truth.push([row.truth.lon,row.truth.lat]);else flush('truth')}
  Object.keys(paths).forEach(flush)
  for(const {event:e} of vehicles){
   const raw=e.gps_position?.available ? e.gps_position : null
   for(const [kind,pos] of [['raw-marker',raw],['vehicle',e.selected_position]] as const){
    if(pos && Number.isFinite(pos.lat) && Number.isFinite(pos.lon)){
     features.push({type:'Feature',properties:{kind,id:e.vehicleId,status:e.integrity_status,selected:e.vehicleId===selected,label:kind==='raw-marker'?e.vehicleId+' · GPS':e.vehicleId},geometry:{type:'Point',coordinates:[pos.lon,pos.lat]}})
    }
   }
  }
  return {type:'FeatureCollection',features} as GeoJSON.FeatureCollection
 },[vehicles,history,selected,predicted,truth])
 latestData.current=data
 useEffect(()=>{
  if(!node.current)return
  let m:maplibregl.Map
  try {
   m=new maplibregl.Map({
    container:node.current,center:[77.5946,12.9716],zoom:10,attributionControl:{compact:true},
    style:{version:8,sources:{},layers:[{id:'background',type:'background',paint:{'background-color':'#171a21'}}]},
   })
  } catch {
   setMapError(true)
   return
  }
  map.current=m
  m.addControl(new maplibregl.NavigationControl(),'bottom-right')
  const observer=new ResizeObserver(()=>m.resize())
  observer.observe(node.current)
  m.on('style.load',()=>{
   m.addSource('fleet',{type:'geojson',data:latestData.current})
   for(const [kind,c,dash] of [['gps','#c9b1ff',[2,2]],['selected','#c5f465',null],['predicted','#a581ff',[1,2]],['truth','#57c9e8',[1,1]]] as const){
    const filter:maplibregl.FilterSpecification=['==',['get','kind'],kind]
    m.addLayer({id:kind+'-outline',type:'line',source:'fleet',filter,paint:{'line-color':'#0b0b0d','line-width':6}})
    m.addLayer({id:kind,type:'line',source:'fleet',filter,paint:{'line-color':c,'line-width':kind==='selected'?3.5:2.5,...(dash?{'line-dasharray':[...dash]}:{})}})
   }
   m.addLayer({id:'suspicious',type:'circle',source:'fleet',filter:['==',['get','kind'],'suspicious'],paint:{'circle-radius':5,'circle-color':'#ffb94f','circle-stroke-width':1,'circle-stroke-color':'#181818'}})
   setReady(true)
  })
  const basemapRequest=new AbortController()
  // Load the public basemap separately so a slow or failed request cannot block telemetry.
  fetch('https://tiles.openfreemap.org/styles/dark',{signal:basemapRequest.signal})
   .then(response=>{
    if(!response.ok)throw Error('Basemap request failed')
    return response.json() as Promise<maplibregl.StyleSpecification>
   })
   .then(style=>{if(!basemapRequest.signal.aborted)m.setStyle(style,{diff:false})})
   .catch(()=>{/* Keep the dark background and live telemetry layers. */})
  return()=>{basemapRequest.abort();observer.disconnect();m.remove();map.current=null}
 },[])
 useEffect(()=>{
  const m=map.current
  if(!m || !ready)return
  ;(m.getSource('fleet') as maplibregl.GeoJSONSource|undefined)?.setData(data)
  const markers=data.features.flatMap(feature=>{
   if(feature.geometry.type!=='Point'||!feature.properties?.id)return []
   const {kind,id,status,selected:current}=feature.properties
   const button=document.createElement('button')
   button.type='button'
   button.className='fleet-marker '+(kind==='raw-marker'?'raw-marker ':'')+(current?'current-marker':'')
   button.style.setProperty('--marker-color',kind==='raw-marker'?'#c9b1ff':color(status))
   button.textContent=feature.properties.label
   button.setAttribute('aria-label',id+(kind==='raw-marker'?' raw GPS observation':' fusion-selected position'))
   button.onclick=()=>choose.current(id)
   return [new maplibregl.Marker({element:button,anchor:kind==='raw-marker'?'top':'bottom'}).setLngLat(feature.geometry.coordinates as [number,number]).addTo(m)]
  })
  return()=>markers.forEach(marker=>marker.remove())
 },[data,ready])
 const followed=vehicles.find(v=>v.event.vehicleId===selected)?.event.selected_position
 const followLon=followed?.lon,followLat=followed?.lat
 useEffect(()=>{
  if(follow&&ready&&followLon!=null&&followLat!=null)map.current?.easeTo({center:[followLon,followLat],zoom:Math.max(12,map.current.getZoom()),duration:450})
 },[follow,ready,followLon,followLat])
 const hasPoints=data.features.some(f=>Boolean(f.properties?.id))
 const fit=()=>{
  const points=data.features.filter(f=>f.properties?.id && f.geometry.type==='Point')
  if(!points.length)return
  const bounds=new maplibregl.LngLatBounds()
  for(const feature of points)if(feature.geometry.type==='Point')bounds.extend(feature.geometry.coordinates as [number,number])
  map.current?.fitBounds(bounds,{padding:48,maxZoom:14,duration:400})
 }
 useEffect(()=>{if(ready&&hasPoints&&!didFit.current){didFit.current=true;if(!follow)fit()}},[ready,hasPoints,follow])
 return <div className="mapwrap"><div ref={node} className="map"/><button className="mapbutton" disabled={!ready||!hasPoints} onClick={()=>{onFit();fit()}} aria-label="Fit map to fleet"><Crosshair size={15}/> Fit fleet</button>{(mapError||!hasPoints||follow&&!followed)&&<div className="mapempty">{mapError?'WebGL map unavailable':follow&&!followed?'Follow paused · fusion position unavailable':'Waiting for GPS or fusion positions'}</div>}</div>
}

function App(){
 const [snapshot,setSnapshot]=useState<Snapshot|null>(null),[connection,setConnection]=useState('Connecting'),[selected,setSelected]=useState<string|null>(null),[history,setHistory]=useState<RecordItem[]>([]),[windowSec,setWindow]=useState(300),[follow,setFollow]=useState(false),[predicted,setPredicted]=useState(false),[evaluation,setEvaluation]=useState(false),[evalData,setEval]=useState<any>(null),[severity,setSeverity]=useState('all'),[vehicleFilter,setFilter]=useState('all'),[now,setNow]=useState(Date.now()/1000)
 useEffect(()=>{let ws:WebSocket;let timer:number;let closed=false;const connect=()=>{setConnection('Connecting');ws=new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/live`);ws.onopen=()=>setConnection('Connected');ws.onmessage=e=>{const d=JSON.parse(e.data);setSnapshot(d);setSelected(s=>d.vehicles.some((v:RecordItem)=>v.event.vehicleId===s)?s:d.vehicles[0]?.event.vehicleId||null)};ws.onclose=()=>{if(!closed){setConnection('Reconnecting');timer=window.setTimeout(connect,2000)}};ws.onerror=()=>ws.close()};connect();const tick=window.setInterval(()=>{setNow(Date.now()/1000);if(ws?.readyState===1)ws.send('ping')},5000);return()=>{closed=true;clearTimeout(timer);clearInterval(tick);ws?.close()}},[])
 useEffect(()=>{if(!selected)return;let active=true;const load=()=>fetch(`/api/vehicles/${encodeURIComponent(selected)}/history?seconds=${windowSec}`).then(r=>r.json()).then(x=>active&&setHistory(x)).catch(()=>{});load();const t=setInterval(load,4000);return()=>{active=false;clearInterval(t)}},[selected,windowSec])
 useEffect(()=>{setEval(null);if(!evaluation||!snapshot?.metrics.evaluation_enabled)return;let active=true;const load=()=>fetch(`/api/evaluation${selected?'?vehicle_id='+encodeURIComponent(selected):''}`).then(r=>r.ok?r.json():null).then(data=>{if(active)setEval(data)}).catch(()=>{if(active)setEval(null)});load();const t=setInterval(load,5000);return()=>{active=false;clearInterval(t)}},[evaluation,selected,snapshot?.metrics.evaluation_enabled])
 const records=snapshot?.vehicles||[], active=records.filter(r=>now-r.received_at<=(snapshot?.metrics.stale_seconds||30)), e=records.find(r=>r.event.vehicleId===selected)?.event, m=snapshot?.metrics
 const selectedHistory=history.filter(r=>r.event.vehicleId===selected)
 const chart=selectedHistory.map(({event:x})=>({time:x.timestamp,trust:x.gps_trust_score,fused:x.fused_anomaly_score,physics:x.evidence.physics_anomaly_score,forest:x.evidence.isolation_forest_score,autoencoder:x.evidence.autoencoder_score,uncertainty:x.position_uncertainty_m,residual:x.evidence.physics_gps_residual_m}))
 const alertGroups=new Map<string,{event:Event;message:string;first:number;latest:number;count:number}>()
 for(const {event} of snapshot?.alerts||[]){
  if(vehicleFilter!=='all'&&event.vehicleId!==vehicleFilter||severity!=='all'&&event.integrity_status!==severity)continue
  for(const reason of event.reasons.length?event.reasons:[{code:event.integrity_status,message:'Integrity alert'}]){
   const key=JSON.stringify([event.vehicleId,reason.code])
   const group=alertGroups.get(key)
   if(group){
    group.first=Math.min(group.first,event.timestamp)
    group.count++
    if(event.timestamp>group.latest){group.latest=event.timestamp;group.event=event}
   }else alertGroups.set(key,{event,message:reason.message,first:event.timestamp,latest:event.timestamp,count:1})
  }
 }
 const alerts=[...alertGroups].sort(([,a],[,b])=>b.latest-a.latest)
 return <div className="shell"><header><div className="brand"><span className="brandmark"><Shield size={16}/></span><b>R3GE <span>Integrity</span></b></div><nav><button className={!evaluation?'active':''} onClick={()=>setEvaluation(false)}>Fleet overview</button><button className={evaluation?'active':''} onClick={()=>setEvaluation(true)}>Simulation evaluation</button></nav><div className="headerstatus"><span className={connection==='Connected'?'dot good':'dot bad'}/>{connection}<span className="divider"/> <Radio size={14}/> Kafka {m?.kafka_connected?'receiving':'connecting'}</div></header>
 <main><div className="intro"><div><div className="eyebrow"><span className="dot good"/> LIVE OPERATIONS <span>/</span> LOCALIZATION INTEGRITY</div><h1>{evaluation?'Simulation evaluation':'Fleet overview'}</h1><p>{evaluation?'Ground truth is synthetic and used only for evaluation.':'Monitor position confidence and sensor evidence across your fleet.'}</p></div><div className="clock"><span>STREAM FRESHNESS</span><b>{m?.last_message_at?now-m.last_message_at<m.stale_seconds?'Live':`Stale · ${Math.floor(now-m.last_message_at)}s`:'Awaiting data'}</b></div></div>
 <section className="stats">{[['Reporting vehicles',m?String(active.length):'—',m?`Active within ${m.stale_seconds}s`: 'Awaiting stream'],['Average GPS trust',fmt(m?.average_trust),'Heuristic score'],['Needs attention',m?String(m.suspicious+m.untrusted):'—',m?`${m.suspicious} suspicious · ${m.untrusted} untrusted`:'Awaiting stream'],['Active anomalies',m?String(m.active_anomalies):'—','Latest vehicle states'],['Position coverage',m?.coverage==null?'—':`${fmt(m.coverage*100,0)}%`,'Active vehicles'],['Join latency',m?.join_latency_ms==null?'—':`${fmt(m.join_latency_ms,0)} ms`,'Mean of latest events']].map(([title,value,sub],i)=><div className="stat" key={title}><span>{title}</span><strong className={i===2&&m&&(m.suspicious+m.untrusted)>0?'amber':i===4||i===1?'metric-highlight':''}>{value}</strong><small>{sub}</small></div>)}</section>
 <div className="topgrid"><section className="panel map-panel"><div className="panelhead"><div><div className="eyebrow">GEOSPATIAL MONITOR</div><h2>Live vehicle map</h2></div><div className="controls"><button onClick={()=>setFollow(!follow)} aria-pressed={follow} className={follow?'on':''}><Compass size={14}/> Follow</button><button onClick={()=>setPredicted(!predicted)} aria-pressed={predicted} className={predicted?'on':''}><Layers size={14}/> Prediction</button></div></div><MapView vehicles={records} history={selectedHistory} onSelect={setSelected} onFit={()=>setFollow(false)} selected={selected} follow={follow} predicted={predicted} truth={evaluation?evalData?.rows||[]:[]}/><div className="mapfoot"><div><i className="key lime"/>Fusion selected <i className="key purple"/>Raw GPS <i className="key amber"/>Suspicious {predicted&&<><i className="key violet"/>Prediction</>}{evaluation&&<><i className="key blue"/>Simulated truth</>}</div><span>{e&&!e.selected_position?'Position withheld by fusion':e?`Selected · ${e.vehicleId}`:'Select a vehicle'}</span></div></section>
 <section className="panel fleet"><div className="panelhead"><div><div className="eyebrow">FLEET STATUS</div><h2>Vehicles <span className="count">{records.length}</span></h2></div><SlidersHorizontal size={16}/></div><div className="fleetlabels"><span>VEHICLE / STATUS</span><span>TRUST</span></div><div className="fleetlist">{records.length===0?<div className="empty">Waiting for live vehicle events</div>:records.map(r=><button className={selected===r.event.vehicleId?'vehicle chosen':'vehicle'} key={r.event.vehicleId} aria-pressed={selected===r.event.vehicleId} onClick={()=>setSelected(r.event.vehicleId)}><span className="vehicon"><Activity size={16}/></span><span className="vehtext"><b>{r.event.vehicleId}</b><small><b className="status-pill" style={{color:color(r.event.integrity_status)}}>{label(r.event.integrity_status)}</b> · {now-r.received_at>(m?.stale_seconds||30)?'Stale':clock(r.received_at)}</small><small>{r.event.selected_position?label(r.event.localization_confidence)+' confidence':'Position withheld'}</small></span><strong className={r.event.gps_trust_score==null?'trust-unknown':r.event.gps_trust_score>=0.6?'trust-high':r.event.gps_trust_score>=0.25?'trust-mid':'trust-low'}>{fmt(r.event.gps_trust_score)}</strong></button>)}</div></section></div>
 <div className="lowergrid"><section className="panel analytics"><div className="panelhead"><div><div className="eyebrow">SELECTED VEHICLE</div><h2>Integrity signals</h2></div><div className="segmented"><button onClick={()=>setWindow(60)} className={windowSec===60?'active':''}>1 min</button><button onClick={()=>setWindow(300)} className={windowSec===300?'active':''}>5 min</button></div></div><div className="legend"><span><i className="key lime"/>GPS trust</span><span><i className="key violet"/>Fusion score</span><span><i className="key amber"/>Physics score</span><span><i className="key blue"/>Isolation forest</span><span><i className="key purple"/>Autoencoder</span></div><p className="hint">Heuristic indicators · scores are not probabilities</p><div className="chart">{chart.length?<ResponsiveContainer width="100%" height="100%"><AreaChart data={chart}><CartesianGrid stroke="#2c2d32" strokeDasharray="3 5" vertical={false}/><XAxis dataKey="time" type="number" scale="time" domain={['dataMin','dataMax']} tickFormatter={clock} tick={{fill:'#85848f',fontSize:10}} minTickGap={40}/><YAxis domain={[0,1]} tick={{fill:'#85848f',fontSize:10}} width={28}/><Tooltip labelFormatter={clock} contentStyle={{background:'#222226',border:'none',borderRadius:8}}/><Area type="linear" isAnimationActive={false} dataKey="trust" stroke="#c5f465" fill="transparent" connectNulls={false} dot={false}/><Area type="linear" isAnimationActive={false} dataKey="fused" stroke="#9b6fff" fill="transparent" connectNulls={false} dot={false}/><Area type="linear" isAnimationActive={false} dataKey="physics" stroke="#f5bd61" fill="transparent" connectNulls={false} dot={false}/><Area type="linear" isAnimationActive={false} dataKey="forest" stroke="#57c9e8" fill="transparent" connectNulls={false} dot={false}/><Area type="linear" isAnimationActive={false} dataKey="autoencoder" stroke="#c2aaff" fill="transparent" connectNulls={false} dot={false}/></AreaChart></ResponsiveContainer>:<div className="empty">Live signal history will appear here</div>}</div><div className="mini"><span>Position uncertainty <b>{fmt(e?.position_uncertainty_m,1)} m</b></span><span>GPS residual <b>{fmt(e?.evidence.physics_gps_residual_m,1)} m</b></span></div><div className="chart smallchart">{chart.length?<ResponsiveContainer width="100%" height="100%"><AreaChart data={chart}><XAxis dataKey="time" type="number" scale="time" domain={['dataMin','dataMax']} tickFormatter={clock} hide/><YAxis tick={{fill:'#85848f',fontSize:10}} width={36}/><Tooltip labelFormatter={clock} contentStyle={{background:'#222226',border:'none'}}/><Area type="linear" isAnimationActive={false} dataKey="uncertainty" stroke="#9b6fff" fill="transparent" dot={false} connectNulls={false}/><Area type="linear" isAnimationActive={false} dataKey="residual" stroke="#f5bd61" fill="transparent" dot={false} connectNulls={false}/></AreaChart></ResponsiveContainer>:null}</div></section>
 <section className="panel evidence"><div className="panelhead"><div><div className="eyebrow">DIAGNOSTICS</div><h2>Engine evidence</h2></div><ArrowUpRight size={17}/></div>{e?<><div className="evheading"><span className="dot" style={{background:color(e.integrity_status)}}/>{label(e.integrity_status)} <small>{e.vehicleId}</small></div>{[['PHYSICS',[['GPS accepted',e.evidence.physics_gps_accepted],['Localization',e.evidence.physics_localization_mode],['Recovery',e.evidence.physics_recovery_status],['Position confidence',e.evidence.physics_position_confidence],['Uncertainty',e.evidence.physics_position_uncertainty_m==null?null:fmt(e.evidence.physics_position_uncertainty_m,1)+' m'],['GPS residual',e.evidence.physics_gps_residual_m==null?null:fmt(e.evidence.physics_gps_residual_m,1)+' m'],['Rejection reasons',e.evidence.physics_rejection_reasons?.join(', ')||'None']]],['ML',[['Isolation forest',e.evidence.isolation_forest_score],['Autoencoder',e.evidence.autoencoder_score],['Combined ML',e.evidence.ml_anomaly_score],['Model ready',e.evidence.ml_model_ready],['Reasons',e.evidence.ml_anomaly_reasons?.join(', ')||'None']]],['FUSION',[['GPS trust',e.gps_trust_score],['Anomaly score',e.fused_anomaly_score],['Integrity',e.integrity_status],['Position source',e.position_source],['Confidence',e.localization_confidence],['Mode',e.fusion_mode],['Join',e.join_status+' · '+fmt(e.join_wait_ms,0)+' ms']]]].map(([title,items]:any)=><div className="evgroup" key={title}><h3>{title}</h3>{items.map(([k,v]:any)=><div key={k}><span>{k}</span><b>{typeof v==='number'?fmt(v):label(v)}</b></div>)}</div>)}{e.reasons.map(r=><p className="explain" key={r.code}>{r.message}</p>)}</>:<div className="empty">Select a vehicle to inspect evidence</div>}</section></div>
 {evaluation&&<section className="panel eval"><div className="panelhead"><div><div className="eyebrow">SIMULATION ONLY</div><h2>Ground truth evaluation</h2></div><span>{evalData?.count??0} matched events</span></div>{evalData?.count? <><div className="evalgrid">{['raw','physics','fusion'].map(k=><div key={k}><span>{k} RMSE</span><b>{fmt(evalData.individual[k].rmse_m,1)} m</b><small>{fmt((evalData.individual[k].coverage??0)*100,0)}% coverage · common RMSE {fmt(evalData.common[k].rmse_m,1)} m</small></div>)}{['precision','recall','f1'].map(k=><div key={k}><span>{k}</span><b>{fmt(evalData[k])}</b></div>)}</div><p className="hint">Common comparison uses {evalData.common_count} observations. Metrics reflect the current in-memory window.</p><div className="tablehead">RECENT MATCHES · INJECTED ANOMALY / RAW ERROR / PHYSICS ERROR / FUSION ERROR</div>{[...evalData.rows].reverse().slice(0,5).map((r:any)=><div className="evalrow" key={r.eventId}><span>{clock(r.timestamp)} · {label(r.anomaly.type)}</span><span>{fmt(r.errors.raw,1)} / {fmt(r.errors.physics,1)} / {fmt(r.errors.fusion,1)} m</span></div>)}</>:<div className="empty">{m?.evaluation_enabled===false?'Enable DASHBOARD_EVALUATION=true on the backend to receive simulation ground truth.':'Waiting for matching live simulation ground truth'}</div>}</section>}
 <section className="panel feed"><div className="panelhead"><div><div className="eyebrow">INTEGRITY EVENTS</div><h2>Live anomaly feed</h2></div><div className="controls"><select aria-label="Filter vehicle" value={vehicleFilter} onChange={e=>setFilter(e.target.value)}><option value="all">All vehicles</option>{records.map(r=><option key={r.event.vehicleId}>{r.event.vehicleId}</option>)}</select><select aria-label="Filter severity" value={severity} onChange={e=>setSeverity(e.target.value)}><option value="all">All severity</option><option value="suspicious">Suspicious</option><option value="untrusted">Untrusted</option><option value="unavailable">Unavailable</option></select></div></div><div className="feedhead"><span>VEHICLE / OBSERVED</span><span>STATUS</span><span>REASON</span><span>TRUST</span></div><div className="feedbody">{alerts.length?alerts.map(([key,a])=><div className="feedrow" key={key}><span><b>{a.event.vehicleId}</b><small>First {clock(a.first)} · Latest {clock(a.latest)}</small></span><span className="badge" style={{color:color(a.event.integrity_status)}}>{label(a.event.integrity_status)}</span><span>{a.message} <b className="occurrences" aria-label={a.count+' occurrences'}>×{a.count}</b></span><strong>{fmt(a.event.gps_trust_score)}</strong></div>):<div className="empty">No matching alerts in the current window</div>}</div></section>
 <footer>R3GE INTEGRITY <span>Live telemetry · synthetic vehicle positions</span><span>{connection} · {m?.kafka_error||'No stream errors reported'}</span></footer></main></div>
}
createRoot(document.getElementById('root')!).render(<App/>)
