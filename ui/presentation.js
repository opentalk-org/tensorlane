import { actionBlocker } from './actions.js'

export const $ = sel => document.querySelector(sel)
export const esc = text => String(text ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;')
export const icon = name => `<svg aria-hidden="true"><use href="#i-${esc(name)}"/></svg>`
export const fmt = n => n == null ? '—' : (/^-?\d+$/.test(n)?BigInt(n):Number(n)).toLocaleString()
export const short = hash => String(hash || '').slice(0, 8)
export const bytes = n => {
  for (const unit of ['B', 'KiB', 'MiB', 'GiB', 'TiB']) {
    if (n < 1024 || unit === 'TiB') return `${+n.toFixed(1)} ${unit}`
    n /= 1024
  }
}
export const empty = text => `<p class="empty">${esc(text)}</p>`
export const option = (v, label = v) => `<option value="${esc(v)}">${esc(label)}</option>`
export const S = { data: { tables: [], nodes: [] }, view: 'graph' }
export const readonly = () => Boolean(S.data.head && S.data.commit !== S.data.head)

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
  if (!n.status) return ''
  return `<span class="state ${esc(n.status)}"><i class="dot ${esc(n.status)}"></i>${esc(n.status)}</span>`
}

export function actions(n) {
  if (S.embedded) {
    const detail = n.invocation || n.persist
    return `<span class="actions"><code class="hash" title="${esc(n.op_hash)}">${esc(short(n.op_hash))}</code>
      <small title="${esc(detail)}">${esc(detail?.split(',')[0])}</small></span>`
  }
  const keep = actionBlocker(n, 'keep', readonly())
  const slice = actionBlocker(n, 'slice', readonly())
  return `<span class="actions">
    <button class="hash" data-action="source" aria-label="Source and AST changes ${esc(n.op_hash)}">
      ${esc(short(n.op_hash))}</button>
    <button data-action="keep" title="${esc(keep || 'Keep cached output')}" ${keep ? 'disabled' : ''}>
      ${icon('keep')}Keep</button>
    <button data-action="slice" title="${esc(slice || 'Refresh first N rows')}" ${slice ? 'disabled' : ''}>
      ${icon('slice')}Slice N</button></span>`
}
