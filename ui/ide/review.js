import { $, esc, icon, short, fmt } from './services.js'
import { displayNames, indexPlan, stateOf, reason, volume, upstream, badge } from './plan.js'

let focus, selection
const pill=n=>n.pruned?'<span class="pill muted">Skipped</span>':`<span class="pill ${esc(stateOf(n))}">${esc(stateOf(n))}</span>`
const actionIcons={reveal:'code',inspect:'eye',run:'run',refreshAll:'refresh',keep:'keep',slice:'slice',
  refresh:'refresh',source:'code',diff:'compare',retry:'refresh',parent:'history',cancel:'close'}
const button=(id,label,disabled=false)=>`<button class="outlined" data-do="${id}" ${disabled?'disabled':''}>${icon(actionIcons[id])} ${label}</button>`
export function renderPlan({plan,nodes,key,stale,tables,file,issue},send) {
  const {labels,stages,counts:groups}=indexPlan(plan)
  const ops=new Map(nodes.map(n=>[n.decision?.name,n]))
  const item=key && labels.get(key)
  const local=d=>d.name.startsWith(file+':')
  const initial=plan.nodes.find(d=>local(d)&&d.state!=='Cached') || plan.nodes.find(local) ||
    plan.nodes.find(d=>ops.has(d.name)) || plan.nodes[0]
  selection=labels.get(selection)?.name || item?.name || initial?.name
  const before=$('#surface').scrollTop
  const status=d=>d.pruned?'Skipped':stateOf(d)
  const nodeName=displayNames(plan.nodes)
  if(!groups.has(focus))focus=undefined
  $('#tools').innerHTML=`<b>${icon('compare')} Plan</b><span title="${esc(plan.destination)}">${icon('branch')} ${esc(plan.branch)}　${esc(short(plan.destination)||'empty')}</span>
    <div class="flex"></div>${issue?`<button id="diagnostic" class="warn" title="${esc(issue.detail)}">Previous plan · ${esc(issue.location)}</button>`:
      stale?'<span class="warn">Previous plan · save and refresh</span>':''}
    <button id="refresh" title="Refresh plan">${icon('refresh')} Replan</button>`
  $('#refresh').onclick=()=>send('refresh')
  if(issue) $('#diagnostic').onclick=()=>send('diagnostic')
  $('#surface').innerHTML=`<div class="review">
    <div class="metrics">${[...groups].map(([state,n])=>`<button class="${state}" data-filter="${state}" aria-pressed="${state===focus}"><strong>${n}</strong> ${state.toLowerCase()}</button>`).join('')}
    <span class="muted" title="Plan ${esc(plan.plan_hash)} · Seed ${esc(plan.seed||'empty')}">${plan.stages.length} scheduled ${plan.stages.length===1?'stage':'stages'}
    ${plan.est_worker_s==null?'':' · ≈ '+fmt(plan.est_worker_s)+' worker seconds'}${plan.est_usd==null?'':' · ≈ $'+fmt(plan.est_usd)}</span>
    ${plan.execution?'<button id="recent">'+icon('history')+esc(plan.execution.status)+' · '+esc(short(plan.execution.run))+'</button>':''}</div>
    ${plan.warnings.map(w=>`<p class="warn">${esc(w)}</p>`).join('')}
    <div class="decisions"><div id="decisions"></div><section id="explain"></section></div></div>`
  if($('#recent')) $('#recent').onclick=()=>send('execution',{})
  function select(name) {
    const d=labels.get(name), n=ops.get(d?.name)
    if(!d)return
    selection=name
    const t=tables.find(t=>t.name===key && n?.tables.includes(key)) || tables.find(t=>n?.tables.includes(t.name)&&!t.temp)
    const direct=new Set(n?.inputs.map(e=>e.id))
    const parents=upstream(nodes,n?.id).slice(1)
    const inputs=parents.filter(p=>direct.has(p.id))
    const indirect=parents.filter(p=>!direct.has(p.id))
    function dependency(p) {
      const name=p.decision?.name||p.name
      const cause=reason(p.decision,true)
      return `<button class="cause" data-name="${esc(p.decision?.name)}" title="${esc(name)}" ${p.decision?'':'disabled'}>
        <span>${esc(nodeName(name))}${cause?`<small>${esc(cause)}</small>`:''}</span>
        ${p.decision?pill(p.decision):''}</button>`
    }
    $('#decisions').querySelectorAll('button').forEach(b=>b.setAttribute('aria-selected',b.dataset.name===name))
    const blocked=stale || !t || t.temp
    const keep=n?.kind==='Compute' && n.shape!=='Reduce' && d.state==='Stale'
    const why=reason(d,true)||reason(d)||(d.pruned?'Skipped because a downstream result is cached.':
      d.state==='Cached'?'The saved result can be reused.':d.state==='New'?'No saved result for this operation.':'')
    const work=stages.get(d)||[]
    const operation=n?.kind==='Sql' ? n.incremental?'Incremental SQL':'Full SQL query' : n?.name
    const storage=({stored:'Stored',temporary:'Temporary',auto:'Automatic'})[d.persistence]||d.persistence
    $('#explain').innerHTML=`<div class="subject"><h2 title="${esc(d.name)}">${esc(nodeName(d.name))}</h2>${pill(d)}</div>
      ${why?`<p class="why">${esc(why)}</p>`:''}
      <div class="actions-row">${button('run','Run',blocked)}${plan.destination?button('inspect','Inspect',blocked):''}${button('reveal','Source',stale||!n?.range)}
      ${plan.destination?button('refreshAll','Refresh',blocked):''}${keep?button('keep','Keep',blocked):''}${plan.destination&&n?.shape==='Map1To1'?button('slice','Refresh slice',blocked):''}</div>
      <dl class="facts">${n?`<dt>Operation</dt><dd title="${esc(n.op_hash)}">${esc(operation)}</dd>`:''}
      ${n?.invocation?`<dt>Invocation</dt><dd>${esc(n.invocation)}</dd>`:''}
      <dt>Storage</dt><dd>${esc(storage)}</dd>
      ${d.pending?'<dt>Plan</dt><dd>Pending observations</dd>':''}
      ${work.map(s=>`<dt>${s.volume?.Dynamic?'Schedule':esc(s.work)}</dt><dd>${esc(volume(s,nodeName))}</dd>`).join('')}</dl>
      ${inputs.length?'<h3>Inputs</h3>':''}
      ${inputs.map(dependency).join('')}
      ${indirect.length?`<details><summary>Further upstream (${indirect.length})</summary></details>`:''}`
    const details=$('#explain details')
    if(details) details.ontoggle=()=>{
      if(details.open && !details.querySelector('button')) details.insertAdjacentHTML('beforeend',indirect.map(dependency).join(''))
    }
    $('#explain').scrollTop=0
    $('#explain').onclick=e=>{
      const action=e.target.closest('[data-do]')?.dataset.do
      const next=e.target.closest('[data-name]')?.dataset.name
      if(action) send(action,{id:n?.id,key:t?.name})
      if(next) {
        if(focus && focus!==status(labels.get(next)||{})) {
          focus=undefined
          list()
          $('.metrics').querySelectorAll('button[data-filter]').forEach(a=>a.setAttribute('aria-pressed','false'))
        }
        select(next)
      }
    }
  }
  function list() {
    const items=plan.nodes.filter(d=>!focus||status(d)===focus)
    const local=[],dependencies=[],internal=[]
    for(const d of items) {
      if(!ops.has(d.name)) internal.push(d)
      else if(d.name.startsWith(file+':')) local.push(d)
      else dependencies.push(d)
    }
    if(!items.some(d=>d.name===selection))selection=items[0]?.name
    const rows=group=>group.map(d=>
        `<button data-name="${esc(d.name)}" title="${esc([d.name,reason(d)||d.persistence].join(' · '))}">
          <span>${esc(nodeName(d.name))}</span><span>${esc(ops.get(d.name)?.name||'—')}</span>
          <span class="${esc(status(d))}">${esc(badge(d,true))}</span></button>`).join('')
    $('#decisions').innerHTML='<div class="headings"><span>Node</span><span>Operation</span><span>Status</span></div>'+
      rows(local)+(local.length&&dependencies.length?'<h3>Dependencies</h3>':'')+rows(dependencies)+
      (internal.length?`<details ${internal.some(d=>d.name===selection)?'open':''}><summary>Other operations (${internal.length})</summary>${rows(internal)}</details>`:'')
    select(selection)
  }
  $('#decisions').onclick=e=>{const n=e.target.closest('[data-name]');if(n)select(n.dataset.name)}
  $('.metrics').onclick=e=>{
    const b=e.target.closest('[data-filter]')
    if(!b) return
    focus=b.dataset.filter===focus?null:b.dataset.filter
    for(const a of $('.metrics').querySelectorAll('[data-filter]'))a.setAttribute('aria-pressed',a.dataset.filter===focus)
    list()
  }
  list()
  $('#surface').scrollTop=before
}

export function renderJob({job,files,readonly},send) {
  const p=job.progress||job
  const status=job.status || (typeof p.state==='string'?p.state:Object.keys(p.state)[0])
  const active=/running|queued/i.test(status)
  $('#tools').innerHTML=`<b>${icon('history')} Run details</b><div class="flex"></div>${button('refresh','Refresh')}
    ${readonly?'':active?button('cancel','Cancel run…'):/failed|partial|cancelled/i.test(status)?button('retry','Retry…'):''}`
  if(job.retry_of) $('#tools').insertAdjacentHTML('beforeend',button('parent','Previous attempt'))
  if(files.length) $('#tools').insertAdjacentHTML('beforeend',
    '<select aria-label="Run file" id="run-file">'+files.map(f=>'<option>'+esc(f)+'</option>').join('')+
    '</select>'+button('source','Run source')+button('diff','Compare to workspace'))
  $('#tools').onclick=e=>{
    const action=e.target.closest('[data-do]')?.dataset.do
    if(action==='source' || action==='diff') send('source',{file:$('#run-file').value,diff:action==='diff'})
    else if(action) send(action)
  }
  const error=job.error?.Runtime || job.error
  if(typeof error==='string' && error.includes(' · Traceback · ')) {
    const [message,trace]=error.split(' · Traceback · ')
    job={...job,error:message,traceback:trace.split(' → ').join('\n')}
  }
  const info={Run:p.run||p.run_id,Branch:job.branch,Git:job.git_sha,Plan:job.plan_hash,Commit:job.commit||job.failed_commit||p.state?.Succeeded||p.state?.Partial,
    'Failed operation':job.failed_node,'Retry of':job.retry_of,Sequence:p.sequence,Leases:job.leases,Cached:job.cached}
  $('#surface').innerHTML=`<div class="review"><h2>${esc(job.run_message||status)}</h2>
    <div class="metrics">${['completed','prefetched','failed'].map(k=>`<span><strong>${fmt(p[k+'_rows'])}</strong> ${k} rows</span>`).join('')}</div>
    <dl>${Object.entries(info).filter(([,v])=>v!=null).map(([k,v])=>`<dt>${esc(k)}</dt><dd>${typeof v==='string' && v.length>=24?
      `<button class="link" data-copy="${esc(v)}" title="Copy ${esc(v)}">${esc(short(v))}</button>`:esc(v)}</dd>`).join('')}</dl>
    ${['error','errors','traceback','logs','attempts','workers'].filter(k=>job[k] && Object.keys(job[k]).length)
      .map(k=>`<h3>${esc(k)}</h3><pre class="${k}">${esc(typeof job[k]==='string'?job[k]:JSON.stringify(job[k],null,2))}</pre>`).join('')}</div>`
  for(const b of document.querySelectorAll('button[data-copy]')) b.onclick=()=>send('copy',b.dataset.copy)
}
