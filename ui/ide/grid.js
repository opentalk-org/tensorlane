import { $, S, esc, empty, modal, notify } from './services.js'

let page, query, draw, observer
const hidden = new Set(), widths = new Map(), queries = []
const json = v => JSON.stringify(v,null,2)
const copy = text => S.copy ? S.copy(text) : navigator.clipboard.writeText(text).catch(e => notify(e.message))

function download(data, format) {
  if (!data?.rows.length) return notify('No rows to export')
  const columns = data.columns.filter(c => data !== page || !hidden.has(c))
  const csv = v => {
    let text = typeof v === 'string' ? v : JSON.stringify(v) ?? ''
    if (typeof v === 'string' && /^\s*[=+@-]/.test(v)) text = "'" + text
    return '"' + text.replaceAll('"','""') + '"'
  }
  const lines = format === 'csv'
    ? [columns.map(csv).join(','),...data.rows.map(r => columns.map(c => csv(r[c])).join(','))]
    : data.rows.map(r => JSON.stringify(Object.fromEntries(columns.map(c => [c,r[c]]))))
  const text = lines.join('\n') + '\n'
  if (S.download) return S.download(text, format)
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([text]))
  a.download = 'rows.' + format
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href),1000)
}
export function setExport(data) { query = data }

function exportDialog(data) {
  const d = modal('Export visible rows',`<p>${data?.rows.length || 0} rows · ${esc(S.data.commit?.slice(0,12))}</p>
    <div class="row"><button class="outlined" id="csv">CSV</button><button class="outlined" id="jsonl">JSONL</button></div>`)
  for (const f of ['csv','jsonl']) $('#'+f).onclick = () => { d.close(); download(data,f) }
}
function tool(target,name,action) {
  const b=document.createElement('button')
  b.textContent=name
  b.dataset.tool=name
  b.onclick=action
  target.append(b)
}
export function remember(sql) {
  const i=queries.indexOf(sql)
  if (i>=0) queries.splice(i,1)
  if (sql.length<65536) queries.unshift(sql)
  if (queries.length>20) queries.pop()
}
export function history() {
  tool($('#sqlbar'),'History',() => {
    const d = modal('Session queries',queries.map((q,i) =>
      `<button class="query-link" data-query="${i}">${esc(q)}</button>`).join('') || empty('Run a query to start a history.'))
    d.querySelectorAll('[data-query]').forEach(b => b.onclick = () => {
      d.close()
      $('#query').value = queries[b.dataset.query]
      if ($('#console').hidden) $('#sql-toggle').click()
    })
  })
  tool($('#sqlbar'),'Export results',() => exportDialog(query))
}
export function enhancements() {
  hidden.clear()
  if(S.embedded&&!S.data.remote)hidden.add('_id')
  widths.clear()
  const actions=$('#detail .tabs')
  if(S.embedded && !S.data.remote) {
    $('#cancel').insertAdjacentHTML('afterend','<label>Rows <select aria-label="Rows per page" id="page-size"><option>50</option><option>100</option><option>250</option></select></label>')
  }
  tool(actions,'Choose columns',() => {
    const d=modal('Visible columns',page.columns.map(c =>
      `<label class="choice"><input type="checkbox" value="${esc(c)}" ${hidden.has(c)?'':'checked'}>${esc(c)}</label>`).join(''))
    d.querySelectorAll('input').forEach(box=>box.onchange=()=>{
      if (!box.checked && page.columns.filter(c=>!hidden.has(c)).length<=1) {box.checked=true;return}
      if(box.checked) hidden.delete(box.value)
      else hidden.add(box.value)
      draw()
    })
  })
  tool($('#detail .tabs'),'Export',()=>exportDialog(page))
}

// Only mount visible rows in the IDE. Browsers also use the window for
// wide pages. The backing buffer is bounded independently by the reader.
export function renderRows(host,columns,rows,header,cell,message) {
  observer?.disconnect()
  host.onscroll=null
  page={columns,rows}
  const rowHeight=S.embedded?30:35
  draw=()=>{
    if(!rows.length) {host.innerHTML=empty(message);return}
    const cols=columns.filter(c=>!hidden.has(c))
    if(!cols.length) {cols.push(columns[0]);hidden.delete(columns[0])}
    host.innerHTML=`<table class="records" style="table-layout:fixed">
      <colgroup>${cols.map(c=>`<col style="width:${widths.get(c) || (c==='_pos'?84:168)}px">`).join('')}</colgroup>
      <thead><tr>${cols.map(c=>`<th>${header(c)}<span class="grip" role="separator" title="Drag to resize"></span></th>`).join('')}</tr></thead>
      <tbody></tbody></table>`
    const table=host.querySelector('table'), body=table.tBodies[0]
    table.style.minWidth='100%'
    const size=()=> {table.style.width=[...table.querySelectorAll('col')].reduce((n,col)=>n+parseInt(col.style.width),0)+'px'}
    size()
    table.querySelectorAll('.grip').forEach((el,i)=>{
      el.onpointerdown=e=>{
        const col=table.querySelectorAll('col')[i], x=e.clientX, width=parseInt(col.style.width)
        el.setPointerCapture(e.pointerId)
        el.onpointermove=p=>{
          const w=Math.min(1500,Math.max(58,width+p.clientX-x))
          widths.set(cols[i],w)
          col.style.width=w+'px'
          size()
        }
        el.onlostpointercapture=()=>{el.onpointermove=null}
      }
    })
    let last
    const paint=()=>{
      const windowed=S.embedded || rows.length*cols.length>1200
      const start=windowed?Math.max(0,Math.floor(host.scrollTop/rowHeight)-5):0
      const end=windowed?Math.min(rows.length,start+Math.ceil(host.clientHeight/rowHeight)+11):rows.length
      if(last===start+':'+end) return
      last=start+':'+end
      const pad=n=>n?`<tr aria-hidden="true" style="height:${n*rowHeight}px"></tr>`:''
      body.innerHTML=pad(start)+rows.slice(start,end).map((r,i)=>
        `<tr data-row="${start+i}">${cols.map(c=>cell(r[c],start+i,c)).join('')}</tr>`).join('')+pad(rows.length-end)
    }
    host.onscroll=paint
    observer?.disconnect()
    observer=new ResizeObserver(paint)
    observer.observe(host)
    paint()
  }
  draw()
}

function nested(value,depth=0) {
  if (!value || typeof value !== 'object' || depth>8)
    return `<code>${esc(JSON.stringify(value))}</code>`
  const fields=Object.entries(value)
  const spark=Array.isArray(value) && value.length>1 && value.length<=2048 && value.every(Number.isFinite)
  let chart=''
  if(spark) {
    const min=Math.min(...value), span=(Math.max(...value)-min)||1
    const points=value.map((y,i)=>[i*320/(value.length-1),58-(y-min)*54].join(',')).join(' ')
    chart=`<svg class="spark" viewBox="0 0 320 62"><polyline points="${points}" stroke="currentColor" fill="none"/></svg>`
  }
  return chart+`<details ${depth===0?'open':''}><summary>${fields.length} ${Array.isArray(value)?'elements':'fields'}</summary>
    ${fields.slice(0,100).map(([k,v])=>`<div><b>${esc(k)}</b> ${nested(v,depth+1)}</div>`).join('')}
    ${fields.length>100?'Showing first 100. Copy JSON for all fields.':''}</details>`
}
export function details(row,trace) {
  if (!S.embedded) return trace(row)
  const d=modal('Row ' + (row._pos ?? ''),`<div class="row"><button id="copy" class="outlined">Copy JSON</button>
    <button id="lineage" class="outlined">Trace row</button></div>
    <div class="nested">${nested(Object.fromEntries(Object.entries(row).sort(([a],[b])=>Number(a.startsWith('_'))-Number(b.startsWith('_')))))}</div>`)
  $('#copy').onclick=()=>copy(json(row))
  $('#lineage').onclick=()=>{d.close();trace(row)}
}
