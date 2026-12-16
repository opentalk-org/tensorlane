import { $, S, esc, icon, option, readonly, empty, short, notify } from './app.js'
import { syntax } from './syntax.js'

export function label(n) {
  const name = n.runtime || n.kind
  return name === 'Sql' ? 'SQL' : name
}
export function badge(n) {
  const kind = label(n)
  const glyph = { SQL: 'sql', Input: 'table', Union: 'union', Loop: 'loop' }[kind] || 'code'
  return `<span class="glyph ${esc(kind)}" title="${esc(kind)}">${icon(glyph)}</span>`
}
export function status(n) {
  return `<span class="state ${esc(n.status)}"><i class="dot ${esc(n.status)}"></i>${esc(n.status)}</span>`
}

export function actions(n) {
  const block = readonly() || !n.tables?.length
  const hint = readonly() ? 'Historical commit is read-only' : 'No materialized target'
  const pin = !n.keep ? 'No matching cache selector' : block ? hint : 'Keep cached output'
  return `<span class="actions">
    <button class="hash" data-action="source" aria-label="Source and AST changes ${esc(n.op_hash)}">
      ${esc(short(n.op_hash))}</button>
    <button data-action="keep" title="${esc(pin)}" ${block || !n.keep ? 'disabled' : ''}>
      ${icon('keep')}Keep</button>
    <button data-action="slice" title="${block ? hint : 'Refresh first N rows'}" ${block ? 'disabled' : ''}>
      ${icon('slice')}Slice N</button></span>`
}

function hover(button) {
  const id = button.closest('[data-node]')?.dataset.node
  const n = S.data.nodes.find(n => n.id === id)
  if (!n) return
  const tip = $('#hover')
  tip.innerHTML = `<strong>${esc(label(n))} · ${esc(n.name)}</strong>
    <code>${esc(n.op_hash)}</code><h3>AST changes</h3>
    <pre>${esc(n.diff || 'No changes in this version')}</pre>
    ${n.source ? `<h3>Source</h3><pre>${esc(n.source)}</pre>` : ''}`
  tip.hidden = false
  const r = button.getBoundingClientRect()
  tip.style.left = Math.max(8, Math.min(innerWidth - tip.offsetWidth - 8, r.left)) + 'px'
  const top = r.bottom + 8
  tip.style.top = (top + tip.offsetHeight > innerHeight
    ? Math.max(8, r.top - tip.offsetHeight - 8) : top) + 'px'
}
export function bindCode() {
  for (const event of ['pointerover', 'focusin']) {
    $('#workspace').addEventListener(event, e => {
      const button = e.target.closest('.hash')
      if (button) hover(button)
      else $('#hover').hidden = true
    })
  }
  for (const event of ['mouseleave', 'click', 'focusout', 'scroll'])
    $('#workspace').addEventListener(event, () => { $('#hover').hidden = true }, true)
}

// Semantic tokens win over overlapping Tree-sitter captures, including SQL splices.
function lines(tokens) {
  const byLine = new Map()
  for (const t of tokens || []) {
    if (!byLine.has(t.line)) byLine.set(t.line, [])
    byLine.get(t.line).push(t)
  }
  return byLine
}
function color(text, semantic, syntax) {
  const tokens = [...semantic]
  for (const t of syntax) {
    if (!tokens.some(s => s.start < t.start + t.length && t.start < s.start + s.length))
      tokens.push(t)
  }
  let pos = 0, out = ''
  for (const t of tokens.sort((a, b) => a.start - b.start)) {
    if (t.start < pos) continue
    out += esc(text.slice(pos, t.start))
    pos = t.start + t.length
    out += `<span class="t-${esc(t.kind)}">${esc(text.slice(t.start, pos))}</span>`
  }
  return out + esc(text.slice(pos))
}

let filePath, selected, painted
function annotation(n) {
  return `<div class="annotation ${n.id === S.active ? 'selected' : ''}" data-node="${esc(n.id)}">
    ${badge(n)}<button class="name">${esc(n.name || label(n))}</button>${status(n)}${actions(n)}</div>`
}
async function render(file, line) {
  if (!file) return
  selected = file
  filePath = file.path
  $('#files').value = file.path
  const annotations = new Map()
  for (const n of S.data.nodes) {
    if ((n.definition || n.path) !== file.path) continue
    const l = n.line ?? 0
    annotations.set(l, (annotations.get(l) || '') + annotation(n))
  }
  const semantic = lines(file.tokens), rows = file.text.split('\n')
  const source = $('#source')
  const tokens = rows.map((s, i) => color(s, semantic.get(i) || [], []))
  source.innerHTML = rows.map((s, i) =>
    `<div id="line-${i}" class="line"><em>${i + 1}</em><code>${tokens[i]}</code></div>${annotations.get(i) || ''}`).join('')
  source.scrollTop = 0
  if (line != null) scroll(line)
  if (!file.path.endsWith('.tlane')) return
  try {
    const lexical = lines(await syntax(file.text))
    if (selected !== file || !source.isConnected) return
    const cells = source.querySelectorAll('.line code')
    lexical.forEach((list, i) => {
      if (cells[i]) cells[i].innerHTML = color(rows[i], semantic.get(i) || [], list)
    })
    source.dataset.syntax = 'tree-sitter'
  } catch (e) { notify('Syntactic highlighting unavailable · ' + e.message) }
}
function scroll(line) {
  const el = $('#line-' + line)
  if (!el) return
  $('.line.marked')?.classList.remove('marked')
  el.classList.add('marked')
  const source = $('#source')
  source.scrollTop += el.getBoundingClientRect().top - source.getBoundingClientRect().top - 70
}

export function jump(node) {
  const def = node.definition || node.path
  const file = S.data.files.find(f => f.path === def)
  if (file && selected !== file) render(file, node.line)
  else scroll(node.line)
}
export function code() {
  const files = S.data.files
  const el = $('#code')
  if (!files.length) {
    el.innerHTML = empty('No source files at this version')
    return
  }
  if (painted === files) return
  painted = files
  const node = S.data.nodes.find(n => n.id === S.active)
  const file = files.find(f => f.path === filePath) || files.find(f => f.path === node?.definition) ||
    files.find(f => f.path.endsWith('.tlane')) || files[0]
  el.innerHTML = `<div class="toolbar"><label class="picker flex">
    ${icon('code')}<select id="files" aria-label="Source file">
      ${files.map(f => option(f.path)).join('')}</select>${icon('down')}</label>
      <span class="muted">Git snapshot</span></div>
    <div id="source" tabindex="0"></div>`
  $('#files').onchange = e => render(files.find(f => f.path === e.target.value))
  render(file)
}
