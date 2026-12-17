import React, {useEffect, useState} from 'react'
import {createRoot} from 'react-dom/client'
import {Activity, ArrowRight, ArrowUpRight, Braces, Check, ChevronRight, CircleAlert,
  CircleCheck, Clock3, Copy, Gauge, LayoutDashboard, ListFilter, Radio, RotateCcw,
  ShieldAlert, ShieldCheck, SlidersHorizontal, Sparkles, SquareStack, TriangleAlert,
  Waves, X, Zap} from 'lucide-react'
import {Area, AreaChart, CartesianGrid, Cell, Pie, PieChart, ResponsiveContainer,
  Tooltip, XAxis, YAxis} from 'recharts'
import '@fontsource-variable/inter/index.css'
import '@fontsource/ibm-plex-mono/latin-400.css'
import './styles.css'
import {FileCheck2} from 'lucide-react'
import {HeaderTools, Drawer, Topology, Contracts, Clusters} from './Platform.jsx'

const categories = [
  ['valid', 'Valid', '#55e4bc'],
  ['healed', 'Auto-recovered', '#a494ff'],
  ['suppressed', 'Duplicates', '#f6bc69'],
  ['quarantined', 'Quarantined', '#ff788b']
]
const faults = [
  ['schema_drift', 'Schema Drift', SquareStack, 'Rename the amount field'],
  ['corrupted_types', 'Corrupted Types', Braces, 'Mix numeric strings and invalid amounts'],
  ['duplicate_storm', 'Duplicate Storm', Copy, 'Repeat one transaction ID'],
  ['anomaly_spike', 'Anomaly Spike', Activity, 'Send extreme INR amounts']
]
const tabs = [
  ['Overview', LayoutDashboard], ['Incidents', ListFilter], ['Quarantine', ShieldAlert], ['Data Contracts', FileCheck2]
]
const labels = {HEALED: 'Recovered', SUPPRESSED: 'Duplicate', DLQ: 'Quarantined'}
const fmt = n => n == null ? '—' : n.toLocaleString('en-US')
const time = ts => new Date(ts).toLocaleTimeString('en-GB', {hour12: false})
const reason = s => s.toLowerCase().replaceAll('_', ' ')
const pretty = obj => JSON.stringify(obj, null, 2)

async function request(url, payload, signal) {
  const response = await fetch(url, {
    signal, cache: 'no-store',
    ...(payload === undefined ? {} : {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    })
  })
  const data = await response.json().catch(() => ({}))
  if (!response.ok) throw new Error(typeof data.detail === 'string' ? data.detail : 'Request failed (' + response.status + ')')
  return data
}

function useTelemetry() {
  const [metrics, setMetrics] = useState(null)
  const [online, setOnline] = useState(false)
  useEffect(() => {
    let socket, timer, watchdog, closed = false, delay = 500
    function connect() {
      if (closed) return
      socket = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws/telemetry')
      const arm = () => {
        clearTimeout(watchdog)
        watchdog = setTimeout(() => socket.close(), 6500)
      }
      arm()
      socket.onmessage = event => {
        const frame = JSON.parse(event.data)
        if (frame.history) setMetrics(frame)
        setOnline(Boolean(frame.ready))
        delay = 500
        arm()
      }
      socket.onclose = () => {
        clearTimeout(watchdog)
        if (closed) return
        setOnline(false)
        timer = setTimeout(connect, delay)
        delay = Math.min(delay * 2, 8000)
      }
      socket.onerror = () => socket.close()
    }
    connect()
    return () => {
      closed = true
      clearTimeout(timer)
      clearTimeout(watchdog)
      socket?.close()
    }
  }, [])
  return {metrics, online}
}

function Stat({title, value, unit, foot, icon: Icon, color}) {
  return <article className="card stat">
    <div className="flex items-center justify-between">
      <h3>{title}</h3><Icon size={18} strokeWidth={1.8} color={color}/>
    </div>
    <div className="number">{fmt(value)} <small>{unit}</small></div>
    <div className="foot">{foot}</div>
  </article>
}

function Timeline({data}) {
  const [field, setField] = useState('eps')
  const speed = field === 'eps'
  const color = speed ? '#55e4bc' : '#a494ff'
  return <section className="card chart">
    <div className="cardHead">
      <div className="flex items-center gap-2"><Waves size={18} color={color}/><h2>Live traffic</h2></div>
      <div className="seg">
        <button aria-pressed={speed} onClick={() => setField('eps')}>Throughput</button>
        <button aria-pressed={!speed} onClick={() => setField('p95_ms')}>p95 latency</button>
      </div>
    </div>
    <div className="plot">
      {data.length < 2 ? <div className="empty">Collecting samples</div> :
        <ResponsiveContainer width="100%" height="100%">
          <AreaChart data={data} margin={{top: 12, left: -14, right: 30, bottom: 0}}>
            <defs>
              <linearGradient id="signal" x1="0" x2="0" y1="0" y2="1">
                <stop offset="0%" stopColor={color} stopOpacity={0.28}/>
                <stop offset="100%" stopColor={color} stopOpacity={0.008}/>
              </linearGradient>
            </defs>
            <CartesianGrid stroke="#29313e" strokeDasharray="3 5" vertical={false}/>
            <XAxis dataKey="timestamp" tickFormatter={time} minTickGap={35} axisLine={false}
              tickLine={false} tickMargin={10} tick={{fill:'#8996ac', fontSize:10}}/>
            <YAxis axisLine={false} tickLine={false} tickMargin={8} tickCount={5}
              tick={{fill:'#8996ac',fontSize:11}} domain={[0, 'auto']}/>
            <Tooltip labelFormatter={time} contentStyle={{background:'#171f2b',border:'1px solid #364357',borderRadius:8}}
              formatter={v => [fmt(v), speed ? 'events/s' : 'ms']} isAnimationActive={false}/>
            <Area type="monotone" dataKey={field} animationDuration={0} isAnimationActive={false}
              stroke={color} strokeWidth={2.2} fill="url(#signal)" activeDot={{r:4,strokeWidth:0}}/>
          </AreaChart>
        </ResponsiveContainer>}
    </div>
  </section>
}

function Outcomes({counts}) {
  const slices = categories.map(([key,name,color]) => ({name,color,value:counts?.[key] ?? 0}))
  const total = slices.reduce((sum, s) => sum + s.value, 0)
  return <section className="card outcomes">
    <div className="cardHead"><h2>Event outcomes</h2><span className="mono">LAST 60 S</span></div>
    <div className="outcomesBody">
      <div className="donut">
        <ResponsiveContainer width="100%" height="100%">
          <PieChart><Pie data={slices} isAnimationActive={false} innerRadius="76%" outerRadius="97%"
              dataKey="value" stroke="none" startAngle={90} endAngle={-270}>
            {slices.map(s => <Cell key={s.name} fill={s.color}/>)}
          </Pie></PieChart>
        </ResponsiveContainer>
        <div className="donutLabel"><b>{fmt(total)}</b><span>events</span></div>
      </div>
      <div className="legend">
        {slices.map(s => <div key={s.name}>
          <span className="swatch" style={{background:s.color}}/>{s.name}
          <b>{fmt(s.value)}</b>
        </div>)}
      </div>
    </div>
  </section>
}

function Chaos({online, toast, active, inspectFault}) {
  const [count, setCount] = useState(50)
  const [busy, setBusy] = useState(false)
  const [last, setLast] = useState(null)
  async function inject(kind, label) {
    setBusy(true)
    try {
      const response = await request('/api/chaos', {kind, count})
      setLast({...response, label})
      toast(label + ' queued · ' + count + ' events')
    } catch (error) { toast(error.message, true) }
    finally { setBusy(false) }
  }
  return <section className="card chaos">
    <div className="cardHead flex-wrap">
      <div className="flex items-center gap-2">
        <Zap color="#f6bc69" size={17}/><h2>Fault injection</h2>
        <span className="badge">Synthetic</span>
      </div>
      <div className="flex items-center gap-3">
        {last && <button className="trace" onClick={() => inspectFault(last.id)}>View last run <ArrowUpRight size={14}/></button>}
        <select aria-label="Fault batch size" value={count} onChange={e => setCount(Number(e.target.value))}>
          {[10, 50, 100, 500].map(n => <option key={n} value={n}>{n} events</option>)}
        </select>
      </div>
    </div>
    <div className="faultGrid">
      {faults.map(([kind,label,Icon,hint]) => <button key={kind} title={hint}
          disabled={busy || !online} onClick={() => inject(kind,label)}>
        <Icon size={17}/><span>{active?.kind === kind ? 'Injecting…' : label}</span><ArrowUpRight size={14}/>
      </button>)}
    </div>
  </section>
}

function Diff({record}) {
  const actions = record.healing_actions || []
  const suppressed = record.outcome === 'SUPPRESSED'
  return <div className="diff">
    {['before', 'after'].map(side => {
      const changed = actions.map(a => side === 'before' ? (a.from || a.path) : a.path)
      return <div className={'codePane ' + side} key={side}>
        <div className="paneTitle"><span>{side === 'before' ? 'Before' : 'After'}</span>
          <span>{side === 'before' ? 'raw-events' : suppressed ? 'Suppressed' : 'clean-events'}</span>
        </div>
        <pre>{side === 'after' && suppressed ? 'No output · duplicate ID' :
          pretty(record[side + '_payload']).split('\n').map((line,i) => {
            const key = line.match(/^\s*"([^"]+)":/)
            return <span className={key && changed.includes('/'+key[1]) ? 'changed' : ''} key={i}>{line}{'\n'}</span>
          })}</pre>
      </div>
    })}
  </div>
}

function ReplayEditor({record, toast, onReplay, online, pin}) {
  const [text, setText] = useState(pretty(record.before_payload))
  const [busy,setBusy] = useState(false)
  const [done,setDone] = useState(Boolean(record.replayed_at))
  async function send() {
    setBusy(true)
    try {
      const payload = JSON.parse(text)
      if (!payload || Array.isArray(payload) || typeof payload !== 'object') throw Error('Enter a JSON object')
      await request('/api/dlq/' + record.id + '/replay', {payload})
      setDone(true)
      toast('Replay queued for validation · #' + record.id)
      onReplay()
    } catch(error) { toast(error.message, true) }
    finally { setBusy(false) }
  }
  return <div className="replay">
    <div className="cardHead"><h3>Replay payload</h3>
      <button disabled={done} className="trace" onClick={() => setText(pretty(record.before_payload))}>Reset original</button>
    </div>
    <textarea onFocus={pin} aria-label="Replay payload" spellCheck="false" disabled={done}
      value={text} onChange={e => setText(e.target.value)}/>
    <div className="cardHead flex-wrap"><p>Edit the JSON to correct the fault before replay.</p>
      <button className="primary" onClick={send} disabled={!online || busy || done}>
        {done ? <Check size={15}/> : <RotateCcw size={15}/>}{done ? 'Replay queued' : 'Replay record'}
      </button>
    </div>
  </div>
}

function Inspector({page, run, clearRun, online, toast}) {
  const quarantine = page === 'Quarantine'
  const [items,setItems] = useState([])
  const [filter,setFilter] = useState('')
  const [pinned,setPinned] = useState(null)
  const [refresh,trigger] = useState(0)
  const [error,setError] = useState('')
  const [cursor,setCursor] = useState(null)
  const [loaded,setLoaded] = useState(false)
  useEffect(() => {
    let timer, disposed = false
    const controller = new AbortController()
    async function load() {
      const params = new URLSearchParams({limit: '40'})
      if (run) params.set('fault_id', run)
      if (cursor) params.set('before', cursor)
      if (filter) params.set('outcome', filter)
      try {
        const rows = await request((quarantine ? '/api/dlq?' : '/api/incidents?') + params, undefined, controller.signal)
        if (disposed) return
        setItems(quarantine ? rows.map(r => ({...r, before_payload:r.payload, outcome:'DLQ'})) : rows)
        setLoaded(true)
        setError('')
      } catch (e) {
        if (!disposed) setError('Unable to refresh records. Retrying…')
      } finally {
        if (!disposed) timer = setTimeout(load, 2000)
      }
    }
    load()
    return () => { disposed = true; controller.abort(); clearTimeout(timer) }
  }, [filter, quarantine, run, refresh, cursor])
  function reset(next = null) {
    setPinned(null)
    setItems([])
    setLoaded(false)
    setCursor(next)
    trigger(v => v+1)
  }
  const record = pinned || items[0]
  const status = record?.outcome
  return <section className="card inspector">
    <div className="cardHead flex-wrap">
      <div className="flex gap-2 items-center">
        <SlidersHorizontal size={16} color="#9eacc0"/><h2>{quarantine ? 'Open quarantine records' : 'Incident inspector'}</h2>
        {run && <button className="runFilter" onClick={clearRun}>Run {run.slice(0,7)} <X size={13}/></button>}
      </div>
      <div className="flex items-center gap-3">
        {pinned && <button className="trace" onClick={() => setPinned(null)}><Radio size={14}/> Follow latest</button>}
        {!quarantine && <select aria-label="Filter outcome" value={filter} onChange={e => {setFilter(e.target.value);reset()}}>
          <option value="">All outcomes</option>
          {Object.entries(labels).map(([key,label]) => <option key={key} value={key}>{label}</option>)}
        </select>}
      </div>
    </div>
    {error && <p className="error">{error}</p>}
    <div className="split">
      <div className="feed">
        <div className="scroll">
          {items.map(item => <button key={item.id} className={'row ' + (record?.id === item.id ? 'selected' : '')}
              onClick={() => setPinned(item)}>
            <div className="flex items-center gap-2 justify-between">
              <span className={'status '+ item.outcome}>{labels[item.outcome]}</span>
              <time>{time(item.created_at)}</time>
            </div>
            <div className="flex justify-between items-center gap-2">
              <span className="cause truncate">{reason(item.reason_codes.join(', '))}</span><ChevronRight size={14}/>
            </div>
          </button>)}
          {!items.length && <div className="empty">{loaded ? 'No matching incidents' : 'Loading records…'}</div>}
        </div>
        <div className="pager">
          <button disabled={!cursor} onClick={() => reset()}>Latest</button>
          <button disabled={items.length < 40} onClick={() => reset(items.at(-1).id)}>Older <ArrowRight size={12}/></button>
        </div>
      </div>
      {record ? <div className="detail">
        <div className="flex flex-wrap gap-2 items-center justify-between mb-3">
          <div className="flex gap-2 items-center">
            {status === 'DLQ' ? <TriangleAlert size={16} color="#ff788b"/> : <Sparkles size={16} color="#a494ff"/>}
            <b>Incident #{record.id}</b>{record.contract_version && <span className="badge">v{record.contract_version}</span>}
          </div>
          <code className="eventId">{record.event_id || 'Missing event ID'}</code>
        </div>
        <div className="tags">{record.reason_codes.map(s => <span key={s}>{s}</span>)}</div>
        {status === 'DLQ' ?
          <ReplayEditor pin={() => setPinned(record)} key={record.id} record={record} online={online} toast={toast}
            onReplay={() => {if (quarantine) reset(); else {setPinned({...record,replayed_at:true});trigger(n=>n+1)}}}/> :
          <><Diff record={record}/>
            <details><summary>Healing actions ({record.healing_actions.length})</summary>
              <pre>{pretty(record.healing_actions)}</pre></details></>}
      </div> : <div className="empty flex-col gap-3">
        <ShieldCheck size={32} color="#55e4bc"/>
        {quarantine ? 'No open records in this view' : 'Select a record to inspect its payload'}
      </div>}
    </div>
  </section>
}

function App() {
  const [drawer,open]=useState(null)
  const {metrics:m,online} = useTelemetry()
  const [page,setPage] = useState('Overview')
  const [run,setRun] = useState('')
  const [notice,setNotice] = useState(null)
  useEffect(() => {
    if (!notice) return
    const timer = setTimeout(() => setNotice(null), 4500)
    return () => clearTimeout(timer)
  }, [notice])
  const toast = (message,bad=false) => setNotice({message,bad})
  function go(name, id='') {
    setPage(name); setRun(id); window.scrollTo({top:0})
  }
  const count = m && Object.values(m.totals).reduce((a,b)=>a+b,0)
  const title = page === 'Data Contracts' ? 'Data contracts' : page === 'Overview' ? 'Pipeline overview' : page === 'Incidents' ? 'Incident history' : 'Dead letter queue'
  return <>
    <header><div className="wrap bar">
      <div className="brand"><div className="logo"><Activity size={22} strokeWidth={2.6}/></div>StreamGuard</div>
      <nav>{tabs.map(([name,Icon]) =>
        <button key={name} onClick={() => go(name)} aria-current={page === name ? 'page' : undefined}>
          <Icon size={15}/>{name}
        </button>)}</nav>
      <HeaderTools open={open} m={m}/>
      <div className={'live '+ (online ? '' : 'offline')}><i/>{online ? 'Live' : m ? 'Reconnecting' : 'Connecting'}</div>
    </div></header>
    <main className="wrap">
      <div className="pageTitle">
        <div>
          <p className="eyebrow"><Radio size={13}/> KAFKA <ChevronRight size={11}/> RAW-EVENTS</p>
          <h1>{title}</h1>
        </div>
        <span className="update"><Clock3 size={14}/>{m ? 'Updated ' + time(m.timestamp) : 'Waiting for telemetry'}</span>
      </div>
      {page === 'Overview' && <>
        <Topology metrics={m}/>
        <section className="stats">
          <Stat title="Throughput" icon={Activity} color="#55e4bc" value={m?.eps} unit="events/s"
            foot={fmt(count) + ' events processed'}/>
          <Stat title="P95 processing time" icon={Gauge} color="#86b5ff" value={m?.p95_ms} unit="ms"
            foot={'Consumer lag · ' + fmt(m?.lag)}/>
          <Stat title="Pipeline health" icon={ShieldCheck} color={m?.health < 95 ? '#f6bc69' : '#55e4bc'} value={m?.health} unit="%"
            foot="Outside quarantine · 60 s"/>
          <Stat title="Auto-recovered" icon={Sparkles} color="#a494ff" value={m?.totals.healed} unit="events"
            foot={fmt(m?.totals.suppressed) + ' duplicates suppressed'}/>
        </section>
        <div className="charts"><Timeline data={m?.history || []}/><Outcomes counts={m?.breakdown}/></div>
        <Chaos online={online} toast={toast} active={m?.active} inspectFault={id => go('Incidents',id)}/>
      </>}
      {page==='Data Contracts' && <Contracts m={m} online={online} go={go} toast={toast}/>}
      {page==='Incidents' && !run && <Clusters m={m} toast={toast}/>}
      {page!=='Data Contracts' && <Inspector key={page+run} page={page} run={run} clearRun={() => setRun('')} online={online} toast={toast}/>}
      <footer><span>StreamGuard · Local cluster</span><span>Pending publications · {fmt(m?.pending)}</span></footer>
    </main>
    {drawer && <Drawer title={drawer} close={()=>open(null)} m={m} online={online} toast={toast}/>}
    {notice && <div role="status" className={'toast '+(notice.bad?'bad':'')}>
      {notice.bad ? <CircleAlert size={17}/> : <CircleCheck size={17}/>}
      {notice.message}<button aria-label="Dismiss" onClick={() => setNotice(null)}><X size={16}/></button>
    </div>}
  </>
}

createRoot(document.getElementById('root')).render(<App/>)
