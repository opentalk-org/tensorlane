import { graph, highlight } from './graph.js'
import { code, jump, bindCode } from './code.js'
import { inspect, bindGrid } from './grid.js'
import { actionBlocker } from './actions.js'

import { $, S, esc, icon, fmt, short, bytes, empty, option, readonly } from './presentation.js'
export * from './presentation.js'
import { connection } from './session.js'

const token = new URLSearchParams(location.hash.slice(1)).get('token')
if (token) history.replaceState(null, '', location.pathname + location.search)
let session = connection('/api/', token), clock, serial = 0
export const api = (route, init) => session.api(route, init)
export const post = (route, body, signal) =>
  session.post(route, { branch: S.data.branch, commit: S.data.commit || undefined, ...body }, signal)

export function notify(message) {
  const el = $('#notice')
  el.textContent = message
  el.hidden = false
  clearTimeout(clock)
  clock = setTimeout(() => { el.hidden = true }, 6500)
}
export function modal(title, content, popover = false) {
  const d = $('#dialog')
  if (d.open) d.close()
  d.classList.toggle('popover', popover)
  d.innerHTML = `<div class="toolbar"><h2>${esc(title)}</h2><div class="flex"></div>
    <button id="dismiss" title="Close">${icon('close')}</button></div><div class="body">${content}</div>`
  $('#dismiss').onclick = () => d.close()
  d.onclick = e => { if (e.target === d) d.close() }
  d.showModal()
  return d
}

function when(seconds) {
  const date = new Date(seconds * 1000)
  return date.toLocaleString(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })
}
function timeline() {
  const { history, commit, head, branch, branches, project } = S.data
  $('#project').textContent = project
  document.title = `${project} / ${branch} · Tensorlane`
  $('#branch').innerHTML = [...new Set([branch, ...branches])].map(b => option(b)).join('')
  $('#branch').value = branch
  $('#commits').textContent = fmt(history.length)
  $('#timeline').innerHTML = history.map(c => `<button data-commit="${esc(c.id)}"
      aria-current="${c.id === commit}" title="${esc(c.message)}&#10;${esc(c.git_sha)}">
      <span class="row"><code>${esc(short(c.git_sha || c.id))}</code>${c.id === head ? '<em>HEAD</em>' : ''}
      <i class="dot ${esc(c.status)}" title="${esc(c.status)}"></i></span>
      <strong>${esc(c.message || c.run_id || 'Untitled run')}</strong>
      <time>${esc(when(c.created_at))}</time></button>`).join('') || empty('No commits on this branch')
  $('#compare').disabled = !commit
  $('#mode').disabled = !readonly() || !head
  $('#mode').classList.toggle('historic', readonly())
  $('#mode').innerHTML = !head ? 'No commits' : readonly()
    ? `${icon('history')} Read-only · ${esc(short(commit))} ${icon('right')}`
    : '<i class="dot cached"></i> Branch head'
}

let poll
function jobs() {
  const { jobs, workers } = S.data
  $('#count').textContent = workers.length
  const job = jobs.find(j => j.branch === S.data.branch) || jobs[0]
  const running = jobs.some(j => ['queued', 'running'].includes(j.status))
  $('#job').innerHTML = job ? `<i class="dot ${esc(job.status)}"></i>${esc(job.status)}
    · ${esc(short(job.run_id))} · ${fmt(job.rows)} rows` : ''
  $('#job').title = job?.error || ''
  clearTimeout(poll)
  if (running) poll = setTimeout(() => reload(undefined, S.data.branch, true), 2000)
}

export function choose(id, focus = false, table, reveal = false) {
  const n = S.data.nodes.find(n => n.id === id)
  S.active = n?.id
  for (const el of document.querySelectorAll('[data-node]'))
    el.classList.toggle('selected', !!id && el.dataset.node === id)
  if (S.view === 'graph') highlight(focus)
  else if (focus && n) jump(n)
  if (reveal) panel('inspector', true)
  inspect(table || n?.tables?.[0] || S.data.tables[0]?.name)
}

function view(name) {
  S.view = name
  for (const b of document.querySelectorAll('[data-view]'))
    b.setAttribute('aria-pressed', b.dataset.view === name)
  $('#graph').hidden = name !== 'graph'
  $('#code').hidden = name !== 'code'
  if (name === 'graph') graph()
  else code()
}

async function reload(commit, branch = S.data.branch, passive = false, table) {
  const seq = ++serial
  if (passive && readonly()) commit = S.data.commit
  $('#refresh').classList.add('spin')
  try {
    const next = await post('state', { commit, branch })
    if (seq !== serial) return
    if ((branch && next.branch !== branch) || (commit && next.commit !== commit))
      throw Error('Workbench returned a different branch or commit')
    if (table && !next.tables.some(t => t.name === table))
      throw Error('No such table at the selected commit')
    const unchanged = passive && next.commit === S.data.commit &&
      next.nodes.every((n, i) => n.status === S.data.nodes[i]?.status)
    S.data = next
    jobs()
    if (!unchanged) {
      timeline()
      const current = table ? next.nodes.find(n => n.tables?.includes(table))
        : next.nodes.find(n => n.id === S.active) || next.nodes.find(n => n.tables?.length) || next.nodes[0]
      S.active = current?.id
      view(S.view)
      choose(S.active, Boolean(table), table || (current?.tables?.includes(S.table) ? S.table : undefined), Boolean(table))
      if (!next.tables.some(t => t.name === S.table)) S.table = undefined
    }
    return true
  } catch (e) {
    $('#branch').value = S.data.branch || ''
    notify(e.message)
    return false
  } finally { if (seq === serial) $('#refresh').classList.remove('spin') }
}

function panel(name, open) {
  document.body.classList.toggle(name + '-open', open)
  document.body.classList.toggle(name + '-closed', !open)
  if (name === 'inspector' && !open) document.body.classList.remove('wide')
  if (open && matchMedia('(max-width: 860px)').matches) {
    document.body.classList.remove((name === 'history' ? 'inspector' : 'history') + '-open')
  }
}
function fields(obj) {
  return `<dl>${Object.entries(obj).map(([k, v]) =>
    `<dt>${esc(k.replaceAll('_', ' '))}</dt><dd>${esc(typeof v === 'object' && v != null
      ? JSON.stringify(v) : k === 'bytes' ? bytes(v) : v ?? '—')}</dd>`).join('')}</dl>`
}
function workers() {
  const list = S.data.workers
  modal('Workers', list.map(w => `<section>${fields(w)}</section>`).join('') ||
    empty('No active workers'), true)
}
function storage() {
  modal('Storage & GC', fields(S.data.storage) + `<button class="outlined" id="gc">Preview garbage collection</button>
    <section id="gc-actions"></section>`, true)
  $('#gc').onclick = async e => {
    const host = $('#gc-actions')
    e.target.disabled = true
    try {
      const plan = await post('gc', { dry_run: true })
      host.innerHTML = `<h3>${bytes(plan.bytes)} reclaimable</h3>` + plan.actions
        .map(a => `<section>${fields(a)}</section>`).join('')
    } catch (e) { host.textContent = e.message }
  }
}

function compare() {
  const { branches, history, commit } = S.data
  modal('Compare versions', `<form id="diff-form"><p>Compare ${esc(short(commit))} with</p>
    <div class="row"><select class="flex" aria-label="Compare with">
    ${history.filter(c => c.id !== commit).map(c => option(c.id, short(c.git_sha) + ' · ' + c.message)).join('')}
    ${branches.map(b => option(b)).join('')}</select><button class="primary">Compare</button></div></form>
    <section id="diff-result"></section>`)
  $('#diff-form').onsubmit = async event => {
    event.preventDefault()
    const out = $('#diff-result')
    out.textContent = 'Comparing chunk manifests…'
    try {
      const d = await post('diff', { other: $('#diff-form select').value })
      out.innerHTML = `<h3>Chunk changes · ${esc(short(d.from))} → ${esc(short(d.to))}</h3>
        <table><thead><tr><th>Table</th><th>Added</th><th>Removed</th><th>Changed</th></tr></thead><tbody>
        ${Object.entries(d.tables).map(([k, v]) => `<tr><td>${esc(k)}</td><td>+${fmt(v.added)}</td>
          <td>−${fmt(v.removed)}</td><td>${fmt(v.changed)}</td></tr>`).join('')}</tbody></table>`
    } catch (e) { out.textContent = e.message }
  }
}

function action(n, kind) {
  if (actionBlocker(n, kind, readonly())) return
  const keep = kind === 'keep', target = n.tables[0]
  const { branch, commit } = S.data
  const d = modal(keep ? 'Keep cached output' : 'Refresh a slice', `<form id="run-form">
    <p>Run <code>${esc(target)}</code> on <strong>${esc(branch)}</strong>.</p>
    ${keep ? `<p>Reuse the cached output of <code>${esc(n.keep)}</code>.</p>` :
      '<label>Refresh first N rows<input name="n" type="number" value="50" min="1" max="9007199254740991" required></label>'}
    <p id="run-message" role="alert"></p><button class="primary">${icon('run')}Start run</button></form>`)
  $('#run-form').onsubmit = async event => {
    event.preventDefault()
    const form = event.target, button = form.querySelector('button')
    button.disabled = true
    try {
      const payload = keep ? { keep: n.keep } : { slice: Number(form.n.value) }
      const { run_id } = await post('run', { branch, commit, target, ...payload })
      d.close()
      notify('Run submitted · ' + run_id)
      await reload()
    } catch (e) {
      form.querySelector('[role=alert]').textContent = e.message
      button.disabled = false
    }
  }
}

async function start() {
  const mode = await (await fetch('/mode.json')).json()
  const selection = new URLSearchParams(location.search)
  const initial = () => reload(selection.get('commit') || undefined,
    selection.get('branch') || mode.branch, false, selection.get('table'))
  if (!mode.hosted && (token || selection.get('connect') !== 'local')) return initial()
  const d = modal('Connect to Tensorlane', `<form id="login">
    <label>Project<input name="project" autocomplete="off" required></label>
    <label>Access token<input name="token" type="password" autocomplete="off" required></label>
    <p id="connection" role="alert"></p><button class="primary">Connect</button></form>`)
  const project = $('#login [name=project]')
  project.value = selection.get('project') || ''
  if (!mode.hosted) {
    project.disabled = true
    project.parentElement.hidden = true
    $('#login [name=token]').focus()
  }
  $('#dismiss').hidden = true
  d.oncancel = e => e.preventDefault()
  d.onclick = null
  $('#login').onsubmit = async e => {
    e.preventDefault()
    const form = e.target
    const base = mode.hosted ? '/v1/' + encodeURIComponent(project.value.trim()) + '/ui/' : '/api/'
    session = connection(base, form.token.value.trim())
    if (await initial()) {
      d.oncancel = null
      form.reset()
      d.close()
    } else $('#connection').textContent = $('#notice').textContent
  }
}

$('#storage').onclick = storage
$('#workers').onclick = workers
$('#refresh').onclick = () => reload(readonly() ? S.data.commit : undefined)
$('#mode').onclick = () => reload()
$('#compare').onclick = compare
$('#branch').onchange = e => reload(undefined, e.target.value)
$('#timeline').onclick = e => {
  const button = e.target.closest('[data-commit]')
  if (button) {
    if (matchMedia('(max-width: 1100px)').matches) panel('history', false)
    reload(button.dataset.commit)
  }
}
for (const name of ['history', 'inspector']) {
  $('#open-' + name).onclick = () => panel(name, true)
  $('#close-' + name).onclick = () => panel(name, false)
}
$('#expand').onclick = e => {
  const wide = document.body.classList.toggle('wide')
  e.currentTarget.innerHTML = icon(wide ? 'shrink' : 'expand')
  e.currentTarget.title = wide ? 'Restore inspector' : 'Expand inspector'
}
$('#switch').onclick = e => {
  const b = e.target.closest('[data-view]')
  if (b && S.view !== b.dataset.view) view(b.dataset.view)
}
$('#workspace').addEventListener('click', e => {
  const el = e.target.closest('[data-node]')
  if (!el) return
  const node = S.data.nodes.find(n => n.id === el.dataset.node)
  const cmd = e.target.closest('[data-action]')?.dataset.action
  if (cmd === 'source') { view('code'); choose(node.id, true) }
  else if (cmd) action(node, cmd)
  else choose(node.id, false, undefined, true)
})
bindCode()
bindGrid()
start().catch(e => notify(e.message))
