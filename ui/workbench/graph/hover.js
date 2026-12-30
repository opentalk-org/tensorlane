// Hover over a function line of a graph card: the editor's hover at the call
// in the .tlane source (the same card the code view shows: signature,
// docstring and the function's code), then the call's arguments and state.
import { h, mount } from '../lib/h.js'
import { ask } from '../host.js'
import { ROOT } from '../program.js'
import { markdown } from '../views/code/markdown.js'
import { fence } from '../lib/fence.js'
import { state } from '../lib/store.js'
import { expand } from './loops.js'

// The pointer must rest this long: a card should not follow a passing pointer.
const DELAY = 600

/** Where `n` is called: its .tlane file and the position of its name there. */
function callSite(n, files) {
  if (n.kind === 'Sql' || n.kind === 'Input') return null   // SQL shows its query (sqlText)
  // Inside a `fn`, the node is located at the outer call; the innermost
  // expansion's `body` is the call in the function's body.
  const inner = n.expansion?.at(-1)?.body
  const path = inner?.file ?? n.path, range = inner?.range ?? n.range
  const line = range?.start.line ?? n.line
  if (!path || line == null) return null
  const text = files.find(f => f.path === path)?.text?.split('\n')[line] ?? ''
  const from = text.indexOf(n.name + '(', range?.start.character ?? 0)
  const character = from >= 0 ? from : text.indexOf(n.name + '(')
  return character >= 0 ? { path, position: { line, character } } : null
}

/**
 * A SQL node's compiled query with its inputs (`$in0`, `$in1`…) named by the
 * tables they read, as written in the source (`${table}`).
 */
function sqlText(n) {
  const tables = expand(state.data)?.tables || []
  const names = new Map(n.inputs.filter(e => /^\$in\d+$/.test(e.slot)).map(e => {
    const t = tables.find(t => t.row.node === e.id && (t.row.port || '') === (e.port || ''))
    return [e.slot, t ? '${' + (t.local ?? t.name.split(':').at(-1)) + '}' : e.slot]
  }))
  // The compiler quotes each input (`"$in0"`); the name replaces the quotes too.
  return n.query.trim().replace(/"?(\$in\d+)(?!\d)"?/g, (all, slot) => names.get(slot) ?? all)
}

/**
 * Attach the hover to `viewport`: `nodeOf(id)` is the graph node of a
 * function line and `files()` the program's sources. Returns a detach function.
 */
export function fnHover(viewport, nodeOf, files) {
  const host = h('div.hover.float', { hidden: true })
  document.body.append(host)
  let timer = 0, ctrl = null, shown = null

  const hide = () => { clearTimeout(timer); ctrl?.abort(); host.hidden = true; shown = null }
  /** Run `fn` after `ms`, instead of what was scheduled. A card still being read for an earlier spot must not open. */
  const later = (fn, ms) => { clearTimeout(timer); if (host.hidden) ctrl?.abort(); timer = setTimeout(fn, ms) }
  // An open card stays a moment, so the pointer can reach it.
  const leaving = () => host.hidden ? hide() : later(hide, 200)
  async function show(line, x, y) {
    const id = line.dataset.fn, n = nodeOf(id)
    if (!n) return
    ctrl?.abort()
    ctrl = new AbortController()
    const signal = ctrl.signal, site = callSite(n, files())
    const [answer] = site
      ? await ask([{ path: site.path, method: 'textDocument/hover',
        params: { textDocument: { uri: ROOT + site.path }, position: site.position } }], signal).catch(() => [{}])
      : [{}]
    if (signal.aborted) return
    const body = n.kind === 'Sql' && n.query ? '```sql\n' + sqlText(n) + '\n```' : answer.result?.contents?.value
    mount(host, body && h('div.hv-md', markdown(body, fence)),
      h('div.hv-meta', line.dataset.summary.split('\n').map(t => h('div', t))))
    host.hidden = false
    shown = id
    const w = host.offsetWidth, hgt = host.offsetHeight
    Object.assign(host.style, {
      left: Math.max(8, Math.min(innerWidth - w - 8, x - 24)) + 'px',
      top: (y + 18 + hgt < innerHeight - 8 ? y + 18 : Math.max(8, y - 12 - hgt)) + 'px' })
  }
  const over = e => {
    if (viewport.classList.contains('dragging')) return hide()
    const line = e.target.closest?.('.sec[data-fn], .opline[data-fn]')
    if (!line) return leaving()
    if (line.dataset.fn === shown) return clearTimeout(timer)
    later(() => show(line, e.clientX, e.clientY), DELAY)
  }
  viewport.addEventListener('pointerover', over)
  viewport.addEventListener('pointerleave', e => { if (!host.contains(e.relatedTarget)) leaving() })
  viewport.addEventListener('pointerdown', hide)
  viewport.addEventListener('wheel', hide, { passive: true })
  host.addEventListener('pointerenter', () => clearTimeout(timer))
  host.addEventListener('pointerleave', leaving)
  return () => { hide(); host.remove() }
}
