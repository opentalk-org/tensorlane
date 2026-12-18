import { $, S, esc, option, fmt, icon, empty, bytes, short, choose, modal, api, post, notify } from './ide/services.js'
import { enhancements, details, renderRows, history, remember, setExport } from './ide/grid.js'

import { play } from './player.js'

function display(value) {
  return typeof value === 'object' && value != null ? JSON.stringify(value) : String(value ?? 'null')
}
function cell(v, index, col) {
  if (v?.media && typeof v.length === 'number')
    return `<td><button class="media" data-column="${esc(col)}" data-index="${index}">
      ${icon('run')}${esc(v.mime)} · ${bytes(v.length)}</button></td>`
  const txt = display(v)
  return `<td class="${v == null ? 'null' : typeof v}" title="${esc(txt.slice(0, 1000))}">
    ${esc(txt.slice(0, 240))}${txt.length > 240 ? '…' : ''}</td>`
}
function table(columns, rows, header = esc) {
  return `<table><thead><tr>${columns.map(c => `<th>${header(c)}</th>`).join('')}</tr></thead>
    <tbody>${rows.map((r, i) => `<tr data-row="${i}">
      ${columns.map(c => cell(r[c], i, c)).join('')}</tr>`).join('')}</tbody></table>`
}

async function media(v) {
  const d = modal('Media preview', '<section id="player"></section><progress></progress>')
  const host = $('#player'), progress = d.querySelector('progress')
  const ctrl = new AbortController()
  let url
  d.addEventListener('close', () => {
    ctrl.abort()
    if (url) URL.revokeObjectURL(url)
  }, { once: true })
  try {
    const kind = { image: 'img', audio: 'audio', video: 'video' }[v.mime.split('/')[0]]
    if (!kind || !/^[a-zA-Z0-9_-]+$/.test(v.media)) throw Error('Unsupported media format')
    const el = document.createElement(kind)
    el.controls = true
    if (kind !== 'img' && await play(el, v.media, ctrl.signal)) {
      host.replaceChildren(el)
      return
    }
    if (v.length > 32 << 20) throw Error('Preview exceeds 32 MiB. Open the media stream in Workbench.')
    const parts = []
    progress.max = v.length
    const chunk = 1 << 20
    for (let start = 0; start < v.length; start += chunk) {
      const end = Math.min(start + chunk, v.length)
      const r = await api('media/' + v.media, {
        headers: { Range: `bytes=${start}-${end - 1}` }, signal: ctrl.signal
      })
      const part = await r.blob()
      if (r.status !== 206 || part.size !== end - start) throw Error('Incomplete media range')
      parts.push(part)
      progress.value = end
    }
    url = URL.createObjectURL(new Blob(parts, { type: v.mime }))
    el.src = url
    el.controls = true
    el.alt = v.mime
    host.replaceChildren(el)
  } catch (e) { host.textContent = e.message }
  finally { progress.hidden = true }
}

let page, tableInfo, scan, key, traceRequest, queryRequest
function tab(name) {
  for (const b of document.querySelectorAll('[data-tab]')) {
    const on = b.dataset.tab === name
    b.setAttribute('aria-pressed', on)
    $('#' + b.dataset.tab).hidden = !on
  }
}
function columnStats(stats = {}) {
  const names = tableInfo.columns
  if(S.embedded && !S.data.remote) {
    $('#columns').innerHTML = `<h3>Stored schema · ${esc(short(S.data.commit))}</h3>
      <div class="scroll"><table><thead><tr><th>Column</th><th>Arrow type</th><th>Producer</th><th>Value version</th></tr></thead>
      <tbody>${names.map(c=>`<tr><td>${esc(c.name)}${c.key?' (key)':''}</td><td>${esc(c.type)}</td>
        <td><button class="link" data-owner="${esc(c.node)}" title="${esc(c.node)}">${esc(short(c.node))}</button></td>
        <td title="${esc(c.version||'')}">${c.version?esc(short(c.version)):c.name.startsWith('_')?'System':'Unknown'}</td></tr>`).join('')}</tbody></table></div>`
    return
  }
  $('#columns').innerHTML = `<h3>Schema &amp; statistics</h3>
    ${stats.scope ? `<p>Parquet ${esc(stats.scope)} · ${fmt(stats.rows)} rows
      · chunk ${fmt(stats.chunk)}${stats.masked ? ' · before masking' : ''}</p>` : ''}
    <div class="scroll"><table><thead><tr><th>Column</th><th>Type</th><th>Min</th><th>Max</th><th>Nulls</th></tr></thead>
    <tbody>${names.map(c => {
      const s = stats.columns?.[c.name]
      return `<tr><td><button class="link" data-owner="${esc(c.node)}">${esc(c.name)}</button></td>
        <td>${esc(c.type)}</td><td>${esc(s?.min ?? '—')}</td><td>${esc(s?.max ?? '—')}</td>
        <td>${fmt(s?.null_count)}</td></tr>`
    }).join('')}</tbody></table></div>`
}
async function trace(row) {
  tab('trace')
  traceRequest?.abort()
  const request = traceRequest = new AbortController()
  const host = $('#trace')
  host.innerHTML = empty('Tracing row…')
  try {
    const d = await post('trace', { table: S.table, position: row._ordinal ?? row._pos, id: row._id }, request.signal)
    if (request.signal.aborted) return
    const keys={row_id:'Row ID',position:'Position',op_hash:'Operation',chunk:'Chunk',snapshot:'Snapshot'}
    host.innerHTML = `<div class="trace-top"><h3>Row ${fmt(d.row._pos)}</h3>
      <span class="trace-meta" title="${esc(d.row._id)}">Git ${esc(short(d.git_sha))} · Run ${esc(short(d.run_id))}</span></div>
      ${d.trace.map((t,i) => `<section>
        <div class="trace-heading"><button class="link" data-owner="${esc(t.node)}" title="${esc(t.table)}">${esc(t.table?.split(':').at(-1) || short(t.node))}</button>
        <span>${esc(t.kind)}${t.position!=null?' · row '+fmt(t.position):''}${t.emission!=null?' · emission '+fmt(t.emission+1):''}</span></div>
        ${t.columns?.length?`<p>${t.columns.slice(0,8).map(c=>{
          const value=t.values && Object.hasOwn(t.values,c)?JSON.stringify(t.values[c]):null
          return esc(c)+(value==null?'':' = <code>'+esc(value.slice(0,96))+(value.length>96?'…':'')+'</code>')
        }).join(' &nbsp; ')}${t.columns.length>8?' +'+(t.columns.length-8)+' columns':''}</p>`:''}
        ${t.error?`<p>${esc(t.error)}</p>`:''}
        ${t.python?`<div class="trace-python"><code>${esc(t.python.call)}</code><button class="outlined" data-inputs="${i}">Copy Python inputs</button></div>`:''}
        <details><summary>Identifiers</summary><dl>
        ${['row_id', 'position', 'op_hash', 'chunk', 'snapshot'].filter(k => t[k] != null)
          .map(k => `<dt>${keys[k]}</dt><dd>${esc(t[k])}</dd>`).join('')}</dl></details>
        ${t.values?`<details><summary>Stored values</summary><pre>${esc(JSON.stringify(t.values,null,2))}</pre></details>`:''}
      </section>`).join('')}`
    for(const button of host.querySelectorAll('[data-inputs]')) {
      button.onclick=()=>{
        const code=d.trace[button.dataset.inputs].python.code
        if(S.copy) S.copy(code)
        else navigator.clipboard.writeText(code).catch(e=>notify(e.message))
      }
    }
    if(d.trace.some(t=>t.values)) {
      const copy=document.createElement('button')
      copy.className='outlined'
      copy.textContent='Copy replay data'
      copy.title='Snapshot, Git revision, row identity and verified inputs'
      copy.onclick=()=>{
        const text=JSON.stringify(d,null,2)
        if(S.copy) S.copy(text)
        else navigator.clipboard.writeText(text).catch(e=>notify(e.message))
      }
      host.querySelector('.trace-top').append(copy)
    }
  } catch (e) { if (e.name !== 'AbortError') host.textContent = e.message }
}

function paint() {
  const { columns, rows, sort, desc, total, scanned, next } = page
  const locked = total > 100000
  $('#summary').textContent = `${fmt(total)} rows · ${fmt(tableInfo.columns.length || columns.length)} column${tableInfo.columns.length === 1 ? "" : "s"}`
  $('#progress').textContent = fmt(rows.length)+' shown'+(scanned==null?'':' · '+fmt(scanned)+' scanned')
  $('#previous').disabled = page.stack.length === 0 || !!scan
  $('#next').disabled = next == null || !!scan
  $('#cancel').hidden = !scan
  const types = new Map(tableInfo.columns.map(field=>[field.name,field.type]))
  renderRows($('#rows'), columns, rows, c =>
    `<button data-sort="${esc(c)}" ${locked ? 'disabled' : ''} title="${locked
      ? 'Global sort is limited to 100,000 rows' : 'Sort by ' + esc(c)}">
      ${esc(c)} ${c === sort ? desc ? '↓' : '↑' : ''}
      ${S.embedded&&types.get(c)&&!c.startsWith('_')?'<small>'+esc(types.get(c))+'</small>':''}</button>`,cell, scan ? 'Scanning…' : next != null ? 'No matches in this range. Continue with Next.' : 'No matching rows')
}
async function load(position = 0, jump = false, stack = [], sort, desc = false) {
  scan?.abort()
  traceRequest?.abort()
  const ctrl = scan = new AbortController()
  const filter = $('#filter').value.trim()
  const pageSize = Number($('#page-size')?.value || 50)
  const rows = []
  let requests = 0
  page = { position, jump, columns: [], total: tableInfo.rows, next: null, scanned: 0,
    stack, rows, sort, desc }
  $('#trace').innerHTML = empty('Select a row in Data to trace its provenance.')
  $('#rows').scrollTop = 0
  paint()
  try {
    do {
      requests++
      const data = await post('rows', { table: S.table, position, jump, filter,
        ...(S.embedded && !S.data.remote ? {continuation:requests>1}:{}),
        sort, desc, limit: pageSize - rows.length }, ctrl.signal)
      if (ctrl.signal.aborted) return
      if (data.schema) tableInfo.columns = data.schema
      if (!rows.length) columnStats(data.stats)
      page.columns = data.columns
      page.total = data.total
      page.next = data.next
      page.scanned = page.scanned == null || data.scanned == null ? null : page.scanned + data.scanned
      rows.push(...data.rows)
      if (typeof data.next === 'number' && !jump && data.next <= position) throw Error('Row scan stopped advancing')
      position = page.next
      jump = false
      if (position == null || rows.length === pageSize || requests >= 8) scan = null
      paint()
    } while (scan === ctrl)
  } catch (e) {
    if (ctrl.signal.aborted) return
    scan = null
    paint()
    $('#rows').innerHTML = empty(e.message)
  }
}
function dataClick(e) {
  const sort = e.target.closest('[data-sort]')?.dataset.sort
  if (sort) {
    $('#position').value = ''
    return load(0, false, [], sort, sort === page.sort && !page.desc)
  }
  const link = e.target.closest('.media')
  if (link) return media(page.rows[Number(link.dataset.index)][link.dataset.column])
  const tr = e.target.closest('tr[data-row]')
  if (tr) details(page.rows[Number(tr.dataset.row)], trace)
}

export function inspect(name) {
  const id = [S.data.branch, S.data.commit, name].join('\n')
  if (key === id && tableInfo && S.data.tables.includes(tableInfo)) return
  scan?.abort()
  traceRequest?.abort()
  queryRequest?.abort()
  $('#results').replaceChildren()
  setExport(null)
  S.table = name
  key = id
  const info = tableInfo = S.data.tables.find(t => t.name === name)
  const el = $('#detail')
  if (!info) {
    el.innerHTML = empty('No stored table at this version')
    return
  }
  el.innerHTML = `<div class="table-info"><label class="picker">${icon('table')}
      <select aria-label="Table" id="tables">${S.data.tables.map(t => option(t.name)).join('')}</select>
      ${icon('down')}</label><span id="summary"></span></div>
    <div class="tabs"><button data-tab="data">Data</button><button data-tab="columns">Columns</button>
      <button data-tab="trace">Trace</button></div>
    <div id="data"><div class="filters">
      <form class="row" id="where">${icon('filter')}<input id="filter" type="search" class="flex"
        placeholder="SQL filter…" aria-label="SQL filter" title="SQL WHERE expression, e.g. score > 0.9">
        <button title="Apply filter">${icon('right')}</button></form>
      <form id="jump"><input id="position" type="number" min="0" max="9007199254740991"
        aria-label="Jump to _pos" placeholder="Jump to _pos" required></form></div>
      <div id="rows" class="scroll"></div><div class="foot">
        <span id="progress" class="flex" role="status"></span>
        <button id="cancel">Cancel scan</button>
        <button id="previous" class="outlined" title="Previous page">${icon('left')}</button>
        <button id="next" class="outlined" title="Next page">${icon('right')}</button></div></div>
    <div id="columns"></div><div id="trace"></div>`
  $('#tables').value = name
  $('#tables').onchange = e => {
    const t = S.data.tables.find(t => t.name === e.target.value)
    choose(t.node, true, t.name)
  }
  el.onclick = e => {
    const btn = e.target.closest('[data-tab]')
    if (btn) tab(btn.dataset.tab)
    const owner = e.target.closest('[data-owner]')?.dataset.owner
    if (owner) choose(owner, true, name)
  }
  tab('data')
  columnStats()
  $('#trace').innerHTML=empty('Select a row in the table to trace its inputs.')
  if (!S.data.commit || info.temp) {
    $('#data').innerHTML = empty(info.temp ? "Temporary outputs are not stored." : "Run this table to inspect its rows.")
    return
  }
  enhancements()
  if (S.embedded && $('#page-size')) $('#page-size').onchange = () => load(0,false,[],page.sort,page.desc)
  $('#rows').onclick = dataClick
  $('#where').onsubmit = e => {
    e.preventDefault()
    $('#position').value = ''
    load()
  }
  $('#jump').onsubmit = e => {
    e.preventDefault()
    load(Number($('#position').value), true)
  }
  $('#cancel').onclick = () => {
    scan?.abort()
    scan = null
    paint()
  }
  $('#next').onclick = () => load(page.next, false, [...page.stack.slice(-99),
    [page.position, page.jump]], page.sort, page.desc)
  $('#previous').onclick = () => load(...page.stack.at(-1), page.stack.slice(0, -1), page.sort, page.desc)
  load()
}

function querySelected() {
  const source = S.table ? '"' + S.table.replaceAll('"', '""') + '"' : 'tables'
  $('#query').value = `SELECT * FROM ${source}\nLIMIT 50`
}
function drawer(open) {
  $('#console').hidden = $('#maximize').hidden = !open
  $('#sql-toggle').setAttribute('aria-expanded', open)
  if (!open) document.body.classList.remove('maximized')
  else {
    if (!$('#query').value) querySelected()
    $('#query').focus()
  }
}
async function execute() {
  const host = $('#results'), button = $('#execute')
  if (button.disabled) return queryRequest?.abort()
  const controller = queryRequest = new AbortController()
  const sql = $('#query').value
  const commit = S.data.commit
  button.disabled = true
  setExport(null)
  const stop = document.createElement('button')
  stop.textContent = 'Cancel'
  stop.onclick = () => controller.abort()
  button.after(stop)
  host.innerHTML = empty('Running query…')
  try {
    const data = await post('sql', { sql },controller.signal)
    if(controller.signal.aborted || commit !== S.data.commit) return
    remember(sql)
    setExport(data)
    if(S.embedded) $('#job').textContent=fmt(data.rows.length)+(data.rows.length===1?' row':' rows')+
      (data.truncated?' · preview truncated':'')+' · '+short(commit)+(S.data.head!==commit?' · Historical snapshot':'')
    host.innerHTML = `<div class="scroll">${table(data.columns, data.rows)}</div>
      <div class="foot">${fmt(data.rows.length)} ${data.rows.length===1?'row':'rows'}${data.truncated ? ' · preview truncated' : ''}
      · ${esc(short(commit))}</div>`
  } catch (e) {
    if (commit === S.data.commit) host.innerHTML = empty(controller.signal.aborted ? 'Query cancelled' : e.message)
  } finally { button.disabled = false; stop.remove() }
}
export function bindGrid() {
  history()
  $('#sql-toggle').onclick = () => drawer($('#console').hidden)
  $('#maximize').onclick = e => {
    const full = document.body.classList.toggle('maximized')
    e.currentTarget.innerHTML = icon(full ? 'shrink' : 'expand')
    e.currentTarget.title = full ? 'Restore console' : 'Maximize console'
  }
  $('#errors').onclick = () => {
    drawer(true)
    $('#query').value = 'SELECT * FROM errors\nLIMIT 50'
    execute()
  }
  $('#query').onkeydown = e => {
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') execute()
  }
  $('#execute').onclick = execute
  $('#insert').onclick = querySelected
}
