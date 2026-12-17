import React, {useEffect, useRef, useState} from 'react'
import {Activity, ArrowRight, Bell, Check, ChevronDown, CircleAlert, Database,
  FileCheck2, Gauge, GitBranch, ListTree, Play, Plus, Radio, RefreshCw,
  ShieldCheck, Sparkles, Timer, X} from 'lucide-react'
import './platform.css'

const number = (n, digits=1) => n == null ? '—' : n.toLocaleString('en-IN',{maximumFractionDigits:digits})
const money = n => n == null ? '—' : '₹' + n.toLocaleString('en-IN',{minimumFractionDigits:2,maximumFractionDigits:2})
const ms = n => n == null ? '—' : number(n,4)+' ms'
const date = d => new Date(d).toLocaleString('en-GB',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit',second:'2-digit'})
const rate = n => number(n)+'/s'
const pretty = o => JSON.stringify(o,null,2)
const blank = {field:'amount',type:'range',severity:'QUARANTINE',strategy:'clamp_range',
  min:'',max:'200000',channel:'upi',pattern:'^[a-z0-9_-]+$',values:'north,south,east,west',seconds:'300',source:'txn_amount'}

async function api(path,method='GET',body) {
  const response=await fetch('/api/'+path,{method,cache:'no-store',
    headers:body ? {'Content-Type':'application/json'} : {},body:body ? JSON.stringify(body) : undefined})
  const data=await response.json().catch(()=>({}))
  if(!response.ok) throw Error(Array.isArray(data.detail) ? data.detail.map(e=>e.msg).join(', ') :
    data.detail || 'HTTP '+response.status)
  return data
}

function Stage({id,label,icon:Icon,detail,selected,select,accent='mint'}) {
  return <button className={'sg-stage '+accent} aria-pressed={selected===id} onClick={()=>select(id)}>
    <Icon size={19}/><strong>{label}</strong><small>{detail}</small>
  </button>
}
function Edge({eps}) {
  return <div className="sg-edge"><span>{rate(eps)}</span><div><ArrowRight size={13}/></div></div>
}

export function Topology({metrics:m}) {
  const [selected,select]=useState('validator')
  const t=m?.topology || {}
  const s=t.stages || {}
  const parts=m?.partitions || [0,1,2,3].map(id=>({id}))
  const view={selected,select}
  const part=parts.find(p=>'p'+p.id===selected)
  const info=part ? 'Partition '+part.id+' · last committed offset '+number(part.offset)+' · mean record age at fetch '+ms(part.age_ms) :
    ({validator:'Validation and routing time per input · active contract v'+(m?.contract_version || '—'),
      healing:'Repair checks per input · '+rate(t.healed_eps)+' healed · '+rate(t.suppressed_eps)+' duplicates suppressed',
      clean:'Accepted + repaired decisions · mean send-to-ack time for clean-events',
      dead:'Quarantine decisions · mean send-to-ack time for dlq-events'})[selected]
  return <>
    <section className="card sg-flow">
      <div className="cardHead"><h2><GitBranch size={17}/> Live pipeline</h2>
        <span className="mono">RAW-EVENTS · {number(m?.lag)} LAG</span></div>
      <div className="sg-map">
        <div className="sg-parts">
          {parts.map(p=><div key={p.id}><button aria-pressed={selected==='p'+p.id} onClick={()=>select('p'+p.id)}>
            <Database size={13}/>P{p.id}<span className={p.lag>0?'sg-warn':''}>lag {number(p.lag)}</span>
          </button><Edge eps={p.eps}/></div>)}
        </div>
        <Stage {...view} id="validator" label="Contract validator" icon={FileCheck2} detail={ms(s.validator)}/>
        <Edge eps={t.input_eps}/>
        <Stage {...view} id="healing" label="Auto-healing engine" icon={Sparkles} detail={ms(s.healing)} accent="purple"/>
        <div className="sg-routes">
          <div><Edge eps={t.clean_eps}/><Stage {...view} id="clean" label="Clean stream" icon={ShieldCheck} detail={ms(s['clean-events'])}/></div>
          <div><Edge eps={t.dlq_eps}/><Stage {...view} id="dead" label="DLQ quarantine" icon={CircleAlert} accent="rose" detail={ms(s['dlq-events'])}/></div>
        </div>
      </div>
      <div className="sg-explain"><Radio size={14}/>{info}</div>
    </section>
    <section className="sg-impact">
      <div className="card"><h3><Sparkles size={16}/> Value auto-recovered</h3><b>{money(m?.impact?.recovered_inr)}</b><small>Cumulative repaired INR amounts</small></div>
      <div className="card"><h3><CircleAlert size={16}/> Value quarantined in DLQ</h3><b>{money(m?.impact?.dlq_inr)}</b><small>Cumulative · {number(m?.impact?.unknown_inr)} without usable INR values</small></div>
      <div className="card"><h3><Timer size={16}/> SLA uptime</h3><b>{number(m?.impact?.sla_uptime_pct,3)}%</b><small>Observed worker availability since upgrade</small></div>
    </section>
  </>
}

export function HeaderTools({open,m}) {
  return <div className="sg-tools">
    <button onClick={()=>open('Benchmarks')}><Gauge size={16}/> Benchmarks</button>
    <button onClick={()=>open('Alerts Feed')}><Bell size={16}/> Alerts <b>{m?.alerts?.length || 0}</b></button>
  </div>
}

function Runs({m,toast,online}) {
  const [history,setHistory]=useState([])
  const [size,setSize]=useState(10000)
  const [pending,setPending]=useState(false)
  const [selected,setSelected]=useState(null)
  const [error,setError]=useState('')
  const running=m?.benchmark?.status==='RUNNING' || history.some(r=>r.status==='RUNNING')
  const busy=running || pending
  useEffect(()=>{
    let active=true,timer
    async function refresh() {
      try {
        const data=await api('benchmark/runs')
        if(active) { setHistory(data); setError('') }
      } catch(e) {if(active) setError(e.message)}
      finally {if(active) timer=setTimeout(refresh,1600)}
    }
    refresh()
    return ()=>{active=false;clearTimeout(timer)}
  },[m?.benchmark?.status,pending])
  async function submit(n) {
    setPending(true)
    try {
      const row=await api('benchmark/run?wait=false','POST',{size:n})
      setSelected(row.id);setHistory(h=>[row,...h.filter(x=>x.id!==row.id)])
      toast('Benchmark started · '+number(n)+' records')
    }catch(e){toast(e.message,true)}
    finally{setPending(false)}
  }
  const run=history.find(r=>r.id===selected) || history[0]
  const card=run?.scorecard
  return <>
    <div className="sg-intro">An unthrottled Kafka burst with 10% repairable and 5% invalid records. Runs share your live pipeline and contribute to its metrics.</div>
    <div className="sg-actions">
      <button className="primary" disabled={busy || !online} onClick={()=>submit(10000)}><Play size={14}/> Run 10K Load Benchmark</button>
      <select aria-label="Benchmark size" value={size} onChange={e=>setSize(Number(e.target.value))}>
        {[100,1000,5000,10000,25000,50000].map(n=><option key={n} value={n}>{number(n)} events</option>)}
      </select>
      <button className="sg-button" disabled={busy || !online} onClick={()=>submit(size)}>Run selected</button>
    </div>
    {error && <p className="error">{error}</p>}
    {running && <div className="sg-info"><Activity size={16}/> Burst in progress · {number(m?.benchmark?.processed ?? 0)} confirmed outputs</div>}
    {run?.failure && <p className="error">{run.failure}</p>}
    {card && <>
      <h3 className="sg-label">{date(run.started_at)} · {number(run.size)} events · started on contract v{run.version}</h3>
      <div className="sg-scores">
        {[['Peak events/s',number(card.peak_eps)],['Mean',ms(card.mean_ms)],['P50',ms(card.p50_ms)],
          ['P95',ms(card.p95_ms)],['P99',ms(card.p99_ms)],['Recovery',number(card.recovery_pct,2)+'%'],
          ['Peak lag',number(card.peak_partition_lag)],['Drain time',ms(card.drain_ms)]].map(([name,val])=>
          <div key={name}><small>{name}</small><b>{val}</b></div>)}
      </div>
      <p className="sg-intro">{card.recovered} of {card.repairable} repairable events healed · {card.quarantined} quarantined · {card.injected_faults} injected faults</p>
      <div className="sg-actions">{card.partition_peaks.map((p,i)=><span key={i} className="badge">P{i} peak · {number(p)}</span>)}</div>
    </>}
    <h2 className="sg-label">Run comparison</h2>
    <div className="sg-table">
      <table><thead><tr>{['Started','Size','Peak/s','Mean ms','P50','P95','P99','Healed','Lag','Drain ms'].map(x=><th key={x}>{x}</th>)}</tr></thead>
        <tbody>{history.map(r=>{
          const s=r.scorecard
          return <tr key={r.id} className={run?.id===r.id?'sg-chosen':''}>
            <td><button onClick={()=>setSelected(r.id)}>{date(r.started_at)}</button></td><td>{number(r.size)}</td>
            {s ? [s.peak_eps,s.mean_ms,s.p50_ms,s.p95_ms,s.p99_ms,s.recovery_pct+'%',s.peak_partition_lag,s.drain_ms].map((v,i)=>
              <td key={i}>{typeof v==='number'?number(v,2):v}</td>) : <td colSpan={8}>{r.status}</td>}
          </tr>
        })}</tbody></table>
      {!history.length && <p className="sg-intro">No benchmark runs yet.</p>}
    </div>
    <p className="sg-intro">Latency spans raw send through output acknowledgement. Peak counts the busiest rolling second. Drain measures time from burst acknowledgement until all four consumers commit through their final burst offsets.</p>
  </>
}

export function Drawer({title,close,m,online,toast}) {
  const ref=useRef(null)
  useEffect(()=>{
    const el=ref.current
    el.showModal()
    return ()=>el.close()
  },[])
  return <dialog ref={ref} aria-label={title} className="sg-drawer" onCancel={close}
        onClick={e=>{if(e.target===ref.current)close()}}>
    <div className="sg-sheet">
      <div className="cardHead"><h1>{title}</h1><button className="sg-button" onClick={close} aria-label="Close drawer"><X size={17}/></button></div>
      {title==='Benchmarks' ? <Runs m={m} toast={toast} online={online}/> : <>
        <p className="sg-intro">Latest 50 alerts · Health below 95% or a cluster exceeding 25 occurrences in five minutes.</p>
        {!m?.alerts?.length && <p className="sg-info">No alerts have fired yet.</p>}
        {m?.alerts?.map(a=><details key={a.id} className="sg-alert">
          <summary><span>{a.payload.type==='HEALTH_BELOW_THRESHOLD' ? 'Health · '+number(a.payload.health,2)+'%' :
             a.payload.failure_code+' · '+a.payload.occurrence_count+' occurrences'}</span>
            <small>{date(a.payload.at)} · {a.delivery}</small><ChevronDown size={15}/></summary>
          <pre>{pretty(a.payload)}</pre></details>)}
      </>}
    </div>
  </dialog>
}

export function Clusters({m,toast}) {
  const [expanded,setExpanded]=useState(false)
  const [rows,setRows]=useState([])
  const [error,setError]=useState('')
  useEffect(()=>{
    if(!expanded)return
    let alive=true
    const load=()=>api('clusters?limit=100').then(data=>{if(alive){setRows(data);setError('')}}).catch(e=>{if(alive)setError(e.message)})
    load()
    const id=setInterval(load,3000)
    return ()=>{alive=false;clearInterval(id)}
  },[expanded])
  async function resolve(id) {
    try {
      await api('clusters/'+id+'/resolve','POST',{})
      setRows(items=>items.map(r=>r.id===id?{...r,status:'RESOLVED'}:r))
      toast('Cluster #'+id+' resolved')
    } catch(e){toast(e.message,true)}
  }
  const list=expanded?rows:(m?.clusters || []).slice(0,4)
  return <section className="card sg-clusters">
    <div className="cardHead"><h2><ListTree size={17}/> Root-cause clusters</h2>
      <button className="trace" onClick={()=>setExpanded(!expanded)}>{expanded?'Show recent':'View history'}</button></div>
    {error && <p className="error">{error}</p>}
    {!list.length && <p className="sg-intro">Waiting for incidents</p>}
    {list.map(r=><details key={r.id}>
      <summary><b className={'sg-'+r.status}>{r.status.replace('_',' ')}</b>
        <span>{r.failure_code} · {r.field_name}</span><small>{r.channel} / {r.region}</small>
        <strong>{r.occurrence_count} events</strong><small>{r.affected_entities.length} entities</small><ChevronDown size={15}/></summary>
      <div className="sg-info">#{r.id} · {date(r.first_seen)} — {date(r.last_seen)} · {r.affected_entities.join(', ') || 'No entity ID'}</div>
      {r.status!=='RESOLVED' && <button className="sg-button" onClick={()=>resolve(r.id)}><Check size={15}/> Resolve cluster</button>}
    </details>)}
  </section>
}

function ruleBody(f) {
  const parameters={}
  if(f.channel)parameters.channel=f.channel
  if(f.type==='range'){
    if(f.min!=='')parameters.minimum=Number(f.min)
    if(f.max!=='')parameters.maximum=Number(f.max)
  }
  if(f.type==='regex')parameters.pattern=f.pattern
  if(f.type==='max_skew')parameters.seconds=Number(f.seconds)
  if(f.type==='enum')parameters.values=f.values.split(',').map(v=>v.trim())
  const body={field_name:f.field,rule_type:f.type,parameters,severity:f.severity}
  if(f.severity==='AUTO_HEAL'){
    body.repair_strategy=f.strategy
    if(f.strategy==='rename_field')parameters.source=f.source
  }
  return body
}

function RuleForm({save,busy}) {
  const [f,set]=useState(blank)
  const setKey=(key,value)=>{
    const change={...f,[key]:value}
    if(key==='type') {
      if(value==='range')change.field='amount'
      if(value==='max_skew')change.field='timestamp'
      if(value==='enum') {change.field='region';change.values=blank.values}
      if(value==='regex')change.field='entity_id'
      change.severity='QUARANTINE'
    }
    if(key==='field')change.severity='QUARANTINE'
    if(key==='severity')change.strategy=options[0]
    set(change)
  }
  const fields=f.type==='range'?['amount']:f.type==='max_skew'?['timestamp']:
    ['event_id','entity_id','region','channel','currency','timestamp',...(f.type==='regex'?['amount']:[])]
  const options=f.type==='range'?['clamp_range','coerce_numeric','rename_field']:
    f.field==='region'?['cache_impute','rename_field']:f.field==='event_id'?[]:['rename_field']
  const input=(k,title,type='text')=><label>{title}<input type={type} step="any" value={f[k]} onChange={e=>setKey(k,e.target.value)}/></label>
  const pick=(k,title,choices)=><label>{title}<select value={f[k]} onChange={e=>setKey(k,e.target.value)}>
    {choices.map(v=><option key={v} value={v}>{v || 'All channels'}</option>)}</select></label>
  return <form className="card sg-form" onSubmit={e=>{e.preventDefault();save('POST',ruleBody(f))}}>
    <h2><Plus size={17}/> New rule</h2>
    <p className="sg-intro">The preset quarantines UPI amounts above ₹2,00,000. Rules apply to the next batch.</p>
    <div className="sg-fields">
      {pick('type','Check',['range','regex','enum','max_skew'])}
      {pick('field','Field',fields)}
      {pick('channel','Only when channel is',['','upi','card','wallet'])}
      {pick('severity','Severity',options.length?['QUARANTINE','AUTO_HEAL']:['QUARANTINE'])}
      {f.type==='range' && <>{input('min','Minimum','number')}{input('max','Maximum','number')}</>}
      {f.type==='enum' && input('values','Values, comma separated')}
      {f.type==='regex' && input('pattern','RE2 full match')}
      {f.type==='max_skew' && input('seconds','Skew in seconds','number')}
      {f.severity==='AUTO_HEAL' && pick('strategy','Repair strategy',options)}
      {f.severity==='AUTO_HEAL' && f.strategy==='rename_field' && input('source','Source field')}
    </div>
    <div className="sg-actions">
      <button className="primary" type="submit" disabled={busy}><Plus size={15}/> Add rule</button>
      <button className="trace" type="button" onClick={()=>set(blank)}>Restore UPI preset</button>
    </div>
  </form>
}

function Probe({toast,online,go}) {
  const [amount,setAmount]=useState('200001')
  const [channel,setChannel]=useState('upi')
  const [result,setResult]=useState(null)
  const [busy,setBusy]=useState(false)
  async function test(e) {
    e.preventDefault()
    setBusy(true);setResult(null)
    try {
      const sample=await api('contracts/probe','POST',{amount:Number(amount),channel})
      for(let i=0;i<20;i++){
        await new Promise(resolve=>setTimeout(resolve,500))
        const state=await api('metrics')
        if(state.partitions[sample.partition].offset>=sample.offset) {
          const [item]=await api('incidents?fault_id='+sample.id)
          setResult({id:sample.id,item})
          return
        }
      }
      throw Error('Probe pending. Check the incident feed.')
    }catch(e){toast(e.message,true)}
    finally{setBusy(false)}
  }
  return <form className="card sg-form" onSubmit={test}>
    <h2><Radio size={17}/> Live contract test</h2>
    <p className="sg-intro">Send one synthetic record through Kafka. An anomaly can still trigger quarantine when a rule is off.</p>
    <div className="sg-fields">
      <label>Channel<select value={channel} onChange={e=>setChannel(e.target.value)}>{['upi','card','wallet'].map(c=><option key={c}>{c}</option>)}</select></label>
      <label>Amount (INR)<input required type="number" min="0.01" max="100000000" step="0.01" value={amount} onChange={e=>setAmount(e.target.value)}/></label>
    </div>
    <button className="sg-button" disabled={busy || !online}><Play size={14}/>{busy?'Processing':'Send test event'}</button>
    {result && <div className="sg-info">{result.item ?
      <button className="trace" type="button" onClick={()=>go('Incidents',result.id)}>
        {result.item.outcome} · {result.item.reason_codes.join(', ')} · Inspect <ArrowRight size={14}/></button> :
      'VALID · accepted without repairs'}</div>}
  </form>
}

export function Contracts({m,online,go,toast}) {
  const [doc,setDoc]=useState(null)
  const [busy,setBusy]=useState(false)
  const [error,setError]=useState('')
  const refresh=()=>api('contracts').then(d=>{setDoc(prev=>prev?.version>d.version?prev:d);setError('')}).catch(e=>setError(e.message))
  useEffect(()=>{refresh()},[m?.contract_version])
  async function save(method,body) {
    setBusy(true)
    try{
      const d=await api('contracts',method,body)
      setDoc(d);setError('');toast('Contract v'+d.version+' active')
    }catch(e){setError(e.message)}
    finally{setBusy(false)}
  }
  return <div className="sg-contracts">
    <div>
      <section className="card sg-rules">
        <div className="cardHead"><h2><FileCheck2 size={17}/> Transaction contract · v{doc?.version || '—'}</h2>
          <button className="trace" onClick={refresh}><RefreshCw size={14}/> Refresh</button></div>
        <p className="sg-intro">{doc?.rules.filter(r=>r.enabled).length || 0} active rules · last local activation {doc?.reload_ms?ms(doc.reload_ms):'at startup'}</p>
        {error && <p role="alert" className="error">{error}</p>}
        {doc?.rules.map(r=><div className="sg-rule" key={r.id}>
          <details><summary><span>{r.field_name}</span><code>{r.rule_type}</code>
            <small>{r.parameters.channel || 'all channels'}</small>
            <span className={'sg-'+r.severity}>{r.repair_strategy || r.severity}</span><ChevronDown size={14}/></summary>
            <pre>{pretty(r)}</pre></details>
          <button className="sg-toggle" role="switch" aria-label={'Toggle '+r.id} aria-checked={r.enabled} disabled={busy || !online}
            onClick={()=>save('PATCH',{id:r.id,enabled:!r.enabled,expected_version:doc.version})}><i/></button>
        </div>)}
      </section>
      <p className="sg-intro">Expand any row for parameters and rule ID. Required fields, safe IDs, finite positive amounts, timestamp parsing, deduplication and Z-score checks remain in force.</p>
    </div>
    <div><RuleForm busy={busy || !online} save={save}/><Probe toast={toast} online={online} go={go}/></div>
  </div>
}
