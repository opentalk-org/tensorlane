import { $, S, esc, option, fmt, icon, empty, bytes, short, choose, modal, api, post, notify } from './app.js'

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

let page, tableInfo, scan, key, traceRequest
function tab(name) {
  for (const b of document.querySelectorAll('[data-tab]')) {
    const on = b.dataset.tab === name
    b.setAttribute('aria-pressed', on)
    $('#' + b.dataset.tab).hidden = !on
  }
}
function columnStats(stats = {}) {
  const names = tableInfo.columns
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
  traceRequest = new AbortController()
  const host = $('#trace')
  host.innerHTML = empty('Tracing row…')
  try {
    const d = await post('trace', { table: S.table, position: row._ordinal, id: row._id }, traceRequest.signal)
    host.innerHTML = `<h3>Row provenance · ${fmt(d.row._pos)}</h3><code>${esc(d.row._id)}</code>
      <p>Git ${esc(short(d.git_sha))} · Run ${esc(d.run_id)}</p>
      ${d.trace.map(t => `<section>
        <button class="link" data-owner="${esc(t.node)}">${esc(t.kind)} · ${esc(t.table || short(t.node))}</button>
        <p>${esc(t.columns?.join(', '))}</p><dl>
        ${['row_id', 'position', 'op_hash', 'chunk', 'snapshot'].filter(k => t[k] != null)
          .map(k => `<dt>${esc(k)}</dt><dd>${esc(t[k])}</dd>`).join('')}</dl>
      </section>`).join('')}`
  } catch (e) { if (e.name !== 'AbortError') host.textContent = e.message }
}

function paint() {
  const { columns, rows, sort, desc, total, scanned, next } = page
  const locked = total > 100000
  $('#summary').textContent = `${fmt(total)} rows · ${fmt(tableInfo.columns.length)} column${tableInfo.columns.length === 1 ? "" : "s"}`
  $('#progress').textContent = `${rows.length} shown · ${fmt(scanned)} scanned`
  $('#previous').disabled = page.stack.length === 0 || !!scan
  $('#next').disabled = next == null || !!scan
  $('#cancel').hidden = !scan
  $('#rows').innerHTML = table(columns, rows, c =>
    `<button data-sort="${esc(c)}" ${locked ? 'disabled' : ''} title="${locked
      ? 'Global sort is limited to 100,000 rows' : 'Sort by ' + esc(c)}">
      ${esc(c)} ${c === sort ? desc ? '↓' : '↑' : ''}</button>`) +
    (!rows.length && !scan ? empty('No matching rows') : '')
}
async function load(position = 0, jump = false, stack = [], sort, desc = false) {
  scan?.abort()
  traceRequest?.abort()
  const ctrl = scan = new AbortController()
  const filter = $('#filter').value.trim()
  const rows = []
  page = { position, jump, columns: [], total: tableInfo.rows, next: null, scanned: 0,
    stack, rows, sort, desc }
  $('#trace').innerHTML = empty('Select a row in Data to trace its provenance.')
  $('#rows').scrollTop = 0
  paint()
  try {
    do {
      const data = await post('rows', { table: S.table, position, jump, filter,
        sort, desc, limit: 50 - rows.length }, ctrl.signal)
      if (ctrl.signal.aborted) return
      if (!rows.length) columnStats(data.stats)
      page.columns = data.columns
      page.total = data.total
      page.next = data.next
      page.scanned += data.scanned
      rows.push(...data.rows)
      if (data.next != null && !jump && data.next <= position) throw Error('Row scan stopped advancing')
      position = page.next
      jump = false
      if (position == null || rows.length === 50) scan = null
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
  if (tr) trace(page.rows[Number(tr.dataset.row)])
}

export function inspect(name) {
  const id = [S.data.branch, S.data.commit, name].join('\n')
  if (key === id && tableInfo && S.data.tables.includes(tableInfo)) return
  scan?.abort()
  traceRequest?.abort()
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
  if (!S.data.commit || info.temp) {
    $('#data').innerHTML = empty(info.temp ? "Temporary outputs are not stored." : "Run this table to inspect its rows.")
    return
  }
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
  $('#next').onclick = () => load(page.next, false, [...page.stack,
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
  if (button.disabled) return
  const commit = S.data.commit
  button.disabled = true
  host.innerHTML = empty('Running query…')
  try {
    const data = await post('sql', { sql: $('#query').value })
    host.innerHTML = `<div class="scroll">${table(data.columns, data.rows)}</div>
      <div class="foot">${fmt(data.rows.length)} rows${data.truncated ? ' · preview truncated' : ''}
      · ${esc(short(commit))}</div>`
  } catch (e) { host.innerHTML = empty(e.message) }
  finally { button.disabled = false }
}
export function bindGrid() {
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
