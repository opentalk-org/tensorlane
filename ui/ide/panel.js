import { $, S, esc, icon, fmt, short, option, modal, notify, bindServices } from './services.js'
import { inspect, bindGrid } from '../grid.js'
import { dag } from './dag.js'
import { renderPlan, renderJob } from './review.js'

const host=acquireVsCodeApi(), pending=new Map()
S.embedded=true
let id=0
function request(type,body,signal) {
  return new Promise((resolve,reject)=>{
    signal?.throwIfAborted()
    const n=++id
    const cancel=()=>{
      pending.delete(n)
      host.postMessage({type:'cancel',id:n})
      reject(signal.reason)
    }
    signal?.addEventListener('abort',cancel,{once:true})
    pending.set(n,m=>{
      signal?.removeEventListener('abort',cancel)
      if(m.error) reject(Error(m.error))
      else resolve(m.result)
    })
    host.postMessage({id:n,type,body})
  })
}
const send=(type,body)=>request(type,body).catch(e=>notify(e.message))
S.copy=text=>{host.postMessage({type:'copy',body:text});notify('Copied to clipboard')}
S.download=(text,format)=>host.postMessage({type:'download',body:{text,format}})
const post=(route,payload,signal)=>request('request',{route,payload},signal)
bindServices({
  post,
  choose(id,focus,table) {
    if(table!==S.table) return send('version',{table,commit:S.data.commit})
    return send('reveal',{id})
  },
  async api(route,{headers,signal}) {
    const [_,start,end]=/^bytes=(\d+)-(\d+)$/.exec(headers.Range)
    const hex=await post('media',{ticket:route.slice(6),start:+start,end:+end},signal)
    const bytes=new Uint8Array(hex.length/2)
    for(let i=0;i<bytes.length;i++) bytes[i]=parseInt(hex.slice(i*2,i*2+2),16)
    return new Response(bytes,{status:206})
  }
})
// Keep Workbench's grid, keyboard actions and query lifecycle. Arrange its
// controls in the two compact rows of the original Fieldgraph explorer.
function arrangeGrid() {
  $('#tools').prepend($('.table-info'))
  const tabs=$('#detail .tabs'), mode=document.createElement('span')
  mode.className='mode-group'
  const where=tabs.querySelector('[data-tab=data]'),sql=$('#sql-toggle')
  where.textContent='WHERE'
  sql.textContent='SQL'
  const toggle=sql.onclick
  const display=open=>{
    document.body.classList.toggle('query-mode',open)
    toggle()
  }
  sql.onclick=()=>display($('#console').hidden)
  for(const tab of tabs.querySelectorAll('[data-tab]')) tab.onclick=()=>{
    if(!$('#console').hidden)display(false)
  }
  mode.append(where,sql)
  tabs.prepend(mode,$('.filters'))
  tabs.querySelector('[data-tab=columns]').textContent='Schema'
  for(const [name,glyph] of [['Choose columns','table'],['Export','down']]) {
    const b=tabs.querySelector('[data-tool="'+name+'"]')
    b.title=name
    b.setAttribute('aria-label',name)
    b.innerHTML=icon(glyph)
  }
  $('#filter').placeholder='Filter rows with SQL…'
  $('#filter').title='Press Enter to filter the current table'
  $('#filter').closest('form').querySelector('button').title='Apply filter (Enter)'
  $('#previous').textContent='‹ Prev'
  $('#next').textContent='Next ›'
  const jump=$('#jump')
  $('#progress').after(jump)
  $('#sqlbar').prepend($('#job'))
}
function explorer({data,table}) {
  S.data=data
  $('#surface').innerHTML='<div id="detail"></div>'
  const tool=(id,glyph,title)=>`<button id="${id}" title="${title}" aria-label="${title}">${icon(glyph)}</button>`
  $('#tools').innerHTML=`<div class="flex"></div><span class="branch">${icon('branch')} ${esc(data.branch)}</span>
    <select id="revision" aria-label="Snapshot"></select>${tool('versions','compare','Compare snapshots')}
    ${tool('graph-link','graph','Pipeline graph')}${tool('errors','history','Run details')}
    ${data.remote?'':tool('explain','question','Explain')}
    ${data.readonly?'':'<button id="run" class="primary">'+icon('run')+' Run</button>'}`
  const versions=[...new Set([data.head,data.commit,...data.history.map(h=>h.commit)])].filter(Boolean)
  const label=h=>(h===data.head?'Head · ':'')+short(h)
  $('#revision').innerHTML=versions.map(c=>option(c,label(c))).join('')
  for(const choice of $('#revision').options) choice.title=data.history.find(c=>c.commit===choice.value)?.message||choice.value
  $('#revision').value=data.commit
  $('#revision').title=$('#revision').selectedOptions[0]?.title||data.commit
  $('#revision').onchange=e=>send('version',{table,commit:e.target.value})
  $('#versions').hidden=versions.length<2 || data.remote
  $('#versions').onclick=()=>{
    modal('Compare snapshots',`<p>${esc(table)} · ${esc(short(data.commit))}</p><div class="row"><select id="other">
      ${versions.filter(c=>c!==data.commit).map(c=>option(c,label(c))).join('')}</select>
      <button id="check" class="primary">Compare</button></div><div id="changes"></div>`)
    $('#check').onclick=async()=>{
      const el=$('#changes')
      el.textContent='Comparing…'
      try {
        const d=await request('compare',{table,commit:$('#other').value})
        el.innerHTML=`<h3>${fmt(d.before)} → ${fmt(d.after)} rows</h3>
          <p>${d.domain?'Same row domain':'Row domain changed'}</p>
          ${d.changes.map(c=>`<p>${esc(c.name)} · ${esc(c.status)}</p>`).join('')}`
      }catch(e){el.textContent=e.message}
    }
    $('#check').click()
  }
  bindGrid()
  inspect(table)
  if($('#where')) arrangeGrid()
  $('#errors').onclick=()=>send('status')
  $('#graph-link').onclick=()=>send('graph',{table})
  if($('#explain')) $('#explain').onclick=()=>send('explain',{table})
  if($('#run')) $('#run').onclick=()=>send('run',{table})
  $('#job').textContent='Snapshot '+short(data.commit)+(data.job?.run_id?' · Run '+short(data.job.run_id):'')
}
window.addEventListener('message',({data:m})=>{
  if(m.id!=null) {
    pending.get(m.id)?.(m)
    pending.delete(m.id)
    return
  }
  if(m.type==='graph') dag(m,send,request,host)
  if(m.type==='plan') renderPlan(m,send)
  if(m.type==='job') renderJob(m,send)
  if(m.type==='inspect') explorer(m)
  if(m.type==='head' && m.head && m.head!==S.data.head) {
    $('#job').classList.add('head-moved')
    $('#job').textContent='Snapshot '+short(S.data.commit)+' · Head moved to '+short(m.head)
    S.data.head=m.head
    if($('#run')) $('#run').disabled=true
    if(![...$('#revision').options].some(o=>o.value===m.head)) $('#revision').add(new Option(short(m.head)+' · New head',m.head))
  }
})
host.postMessage({type:'ready'})
