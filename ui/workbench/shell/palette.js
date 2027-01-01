// Command palette (⌘K): jump to any table, op, file or run, or run a command.
// VS Code-style scopes: `Table:`/`t `, `Op:`/`o `, `Run:`/`r `, `File:`/`f `
// and `>` narrow the list to one group; the prefix becomes a chip.
import { h, icon, mount } from '../lib/h.js'
import { state, set, layout, select, go, sideShown, toggleSide } from '../lib/store.js'
import { shortcut } from '../lib/platform.js'
import { model, kindOf } from '../graph/model.js'
import { load } from '../host.js'
import { complete, ensureFiles } from '../program.js'
import { facets, openPlace } from '../lib/entity.js'
import { exclusive } from './popover.js'
import { canPreview, canRun, RUN_KEYS, togglePreview } from './runactions.js'
import { openRunPop } from './runpop.js'
import { defaultTarget, targetName } from './runtarget.js'
import { active, ended, retry, stopRun } from './runs.js'
import { compare } from '../views/changes/page.js'
import { openRunPlan } from '../views/changes/plan.js'
import { symbols } from '../views/outline.js'
import { rows as runs, openRun, subscribe } from '../views/runs/commits.js'
import { symbol, tableSymbol } from '../lib/symbols.js'
import { fileIcon } from '../lib/fileicons.js'
import { statusOf } from '../views/runs/graph.js'
import { short, ago, compact } from '../lib/format.js'

const plain = name => h('span.glyph', icon(name))

const SCOPES = [
  { group: 'Tables', chip: 'Table', key: 't', re: /^(table:\s*|t\s+)/i, placeholder: 'Go to table or column' },
  { group: 'Operations', chip: 'Op', key: 'o', re: /^(op:\s*|o\s+)/i, placeholder: 'Go to operation definition' },
  { group: 'Runs', chip: 'Run', key: 'r', re: /^(run:\s*|r\s+)/i, placeholder: 'Open run by message, branch or git commit' },
  { group: 'Files', chip: 'File', key: 'f', re: /^(file:\s*|f\s+)/i, placeholder: 'Open source file' },
  { group: 'Commands', chip: '>', key: '>', re: /^>\s*/, placeholder: 'Run command' },
]
const ORDER = ['Commands', 'Presets', 'Tables', 'Operations', 'Definitions', 'Files', 'Runs']
const rowsHint = n => n == null ? '' : `, ${compact(n)} ${n === 1 ? 'row' : 'rows'}`

function tables(d) {
  return model(d).cards.filter(c => c.type === 'table').map(c => ({
    group: 'Tables', label: c.title, hint: (c.file || '') + rowsHint(c.rows), glyph: () => tableSymbol(c.kind),
    words: c.aliases.join(' '), columns: c.columns.map(x => x.name),
    run: () => { select({ table: c.key, node: c.row.node }); go.data(c.key) },
    define: () => { const at = facets({ card: c }).tlane; if (at) { select({ table: c.key, node: c.row.node }); openPlace(at) } },
  }))
}

/** What runs by name: its Run Plan where a run may start, else the file that declares it. */
const presets = d => (d.presets || []).map(name => ({ group: 'Presets', label: name, hint: 'tl.toml', glyph: () => plain('layers'),
  run: () => canRun() ? openRunPlan(name) : go.source('tl.toml') }))

/** The types, actors and `fn` helpers of the .tlane files that are read. */
const definitions = d => d.files.filter(f => f.path.endsWith('.tlane')).flatMap(f => symbols(d, f.path).filter(s => !s.card)
  .map(s => ({ group: 'Definitions', label: s.name, hint: `${s.kind}, ${f.path}:${s.line + 1}`, glyph: () => symbol(s.kind), run: () => go.source(f.path, s.line) })))

/** Every operation at its definition: Python/Rust ops where the editor resolved
 * them (including loop bodies without a graph node), SQL and loops in .tlane. */
function operations(d) {
  const out = [], seen = new Set()
  const titles = new Map()
  for (const c of model(d).cards) for (const id of [c.op?.id, c.row?.node]) if (id && !titles.has(id)) titles.set(id, c.title)
  const jump = (node, path, line) => () => { if (node) select({ node: node.id }); go.source(path, line) }
  for (const f of d.files) {
    if (f.path.endsWith('.tlane')) continue
    for (const s of symbols(d, f.path)) {
      if (s.node) seen.add(s.node.id)
      // Outline lines are 0-based; hints show 1-based like the editor gutter.
      out.push({ group: 'Operations', label: s.name, hint: `${f.path}:${s.line + 1}${rowsHint(s.node?.rows)}`,
        glyph: () => symbol('op', s.node), run: jump(s.node, f.path, s.line) })
    }
  }
  const named = new Set(out.map(o => o.label))
  for (const n of d.nodes) {
    if (n.kind === 'Input' || seen.has(n.id) || (n.kind === 'Compute' && named.has(n.name))) continue
    const kind = kindOf(n)
    const at = n.source ? { path: n.source.file, line: n.source.line - 1 } : n.path ? { path: n.path, line: n.line ?? 0 } : null
    const label = n.kind === 'Compute' ? n.name : titles.get(n.id) || n.name
    out.push({ group: 'Operations', label, words: n.kind === 'Compute' ? '' : n.name, glyph: () => symbol(kind, n),
      hint: (at ? `${at.path}:${at.line + 1}` : n.name) + rowsHint(n.rows), run: at ? jump(n, at.path, at.line) : () => go.lineage({ node: n.id }) })
  }
  return out
}

function commands() {
  const l = state.layout
  const cmd = (label, iconName, run, hint) => ({ group: 'Commands', label, glyph: () => plain(iconName), run, hint })
  // An active run shows no Run to press; the capsule has its progress.
  const target = canRun() && !active() && defaultTarget(state.data)
  return [
    target && cmd(`Plan & Run ${targetName(target)}`, 'play', () => openRunPlan(target), RUN_KEYS),
    target && cmd('Run options…', 'play', () => openRunPop()),
    canPreview() && cmd(state.data.mode === 'plan' ? 'Leave plan preview' : 'Preview plan', 'diff', togglePreview),
    canRun() && active() && cmd('Cancel run', 'stop', () => stopRun()),
    canRun() && !active() && ended() && ended() !== 'Cancelled' && cmd('Retry failed run', 'refresh', () => retry()),
    cmd('SQL query', 'terminal', () => go.sql(), '3'),
    cmd('New SQL query', 'terminal', () => go.sql('')),
    cmd('Show graph', 'graph', () => go.lineage()),
    cmd('Toggle Errors drawer', 'alert', () => layout({ bottomOpen: true, drawer: 'errors' })),
    cmd('Toggle Logs drawer', 'panel', () => layout({ bottomOpen: true, drawer: 'logs' })),
    cmd('Toggle Calls drawer', 'panel', () => layout({ bottomOpen: true, drawer: 'calls' })),
    cmd('View: Run workspace', 'code', () => set({ view: 'run' }), '1'),
    cmd('View: History', 'history', () => set({ view: 'history' }), '2'),
    cmd('View: Fleet & Workers', 'server', () => set({ view: 'fleet' }), '4'),
    cmd('Storage & garbage collection', 'disk', () => set({ view: 'storage' })),
    cmd('Run Tab: Lineage', 'graph', () => go.tab('lineage')),
    cmd('Run Tab: Data', 'table', () => go.tab('data')),
    cmd('Run info', 'info', () => set({ view: 'run', layout: { ...l, bottomOpen: true, drawer: 'info' } })),
    cmd(`${state.live ? 'Pause' : 'Resume'} live polling`, 'refresh', () => set({ live: !state.live })),
    cmd('View: Changes', 'diff', () => set({ view: 'compare', changes: null })),
    cmd('Compare versions', 'diff', () => compare()),
    cmd('Block statistics', 'chart', () => /** @type {HTMLElement | null} */ (document.querySelector('.view:not([hidden]) #stats'))?.click(), 'in a table tab'),
    cmd('Refresh', 'refresh', () => load(), 'reload this commit'),
    cmd(`Switch to ${state.theme === 'dark' ? 'light' : 'dark'} theme`, state.theme === 'dark' ? 'sun' : 'moon',
      () => set({ theme: state.theme === 'dark' ? 'light' : 'dark' })),
    cmd(`${sideShown() ? 'Hide' : 'Show'} sidebar`, 'sidebar', toggleSide, shortcut('⌘B')),
    cmd(`${l.bottomOpen ? 'Hide' : 'Show'} drawer`, 'panel', () => layout({ bottomOpen: !l.bottomOpen }), shortcut('⌘J')),
    state.commit && cmd('Back to branch head', 'branch', () => set({ commit: null })),
  ].filter(Boolean)
}

function entries() {
  const d = state.data
  if (!d) return commands()
  return [
    ...commands(), ...presets(d), ...tables(d), ...operations(d), ...definitions(d),
    ...d.files.map(f => ({ group: 'Files', label: f.path, glyph: () => fileIcon(f.path),
      hint: f.text == null ? '' : `${f.text.split('\n').length} lines`, run: () => go.source(f.path) })),
    ...runs().map(r => ({ group: 'Runs', label: r.title, status: statusOf(r), glyph: () => plain('commit'),
      words: [r.git_sha, r.commit, r.branch, r.run_id].join(' '),
      hint: `${r.branch}, ${short(r.git_sha)}, ${ago(r.created_at)}`, run: () => openRun(r) })),
  ]
}

const SEP = /[\s_./:-]/
/** Fuzzy match: a substring wins, else an in-order subsequence (spaces in the
 * query are ignored). Returns {s: score, at: matched indexes} or null. */
function match(query, text) {
  if (!query) return { s: 0, at: [] }
  const q = query.toLowerCase(), t = String(text ?? '').toLowerCase()
  const i0 = t.indexOf(q)
  if (i0 >= 0) return { s: 200 - i0 + (i0 === 0 || SEP.test(t[i0 - 1]) ? 50 : 0) - t.length / 100,
    at: Array.from(q, (_, k) => i0 + k) }
  const chars = q.replace(/\s+/g, '')
  const at = []
  let s = 0
  for (let j = 0; j < t.length && at.length < chars.length; j++) {
    if (t[j] !== chars[at.length]) continue
    s += j === 0 || SEP.test(t[j - 1]) ? 4 : at.length && at.at(-1) === j - 1 ? 2 : 1
    at.push(j)
  }
  return at.length === chars.length && chars.length ? { s, at } : null
}

/** The label with each run of matched characters wrapped in one highlight span. */
function marked(text, at) {
  if (!at.length) return text
  const hit = new Set(at), out = []
  let i = 0
  while (i < text.length) {
    const on = hit.has(i)
    let j = i
    while (j < text.length && hit.has(j) === on) j++
    out.push(on ? h('b.pal-hl', text.slice(i, j)) : text.slice(i, j))
    i = j
  }
  return out
}

let dismiss = null
/** Close the palette, if it is open. */
export const closePalette = () => dismiss?.()
const closeOthers = exclusive(closePalette)

export function palette() {
  if (document.querySelector('.palette-wrap')) return
  closeOthers()
  let all = entries(), scope = null, shown = [], index = 0
  const input = h('input.pinput', { spellcheck: 'false', 'aria-label': 'Palette query' })
  const chip = h('span.pal-chip', { hidden: true })
  const list = h('div.plist', { role: 'listbox' })
  const legend = h('div.pal-legend', SCOPES.map(sc => h('button.pal-key', { title: `${sc.chip} scope`, onClick: () => { setScope(sc); input.focus() } },
    h('kbd', sc.key === '>' ? '>' : sc.key + ' '), sc.group.toLowerCase())),
  h('span.grow'), h('span', h('kbd', '↑↓'), ' move'), h('span', h('kbd', '↵'), ' open'), h('span', { title: 'Open the definition of a table instead of its rows' }, h('kbd', shortcut('⌘↵')), ' .tlane'), h('span', h('kbd', 'esc'), ' close'))
  const wrap = h('div.palette-wrap', { onPointerdown: e => { if (e.target === wrap) close() } },
    h('div.cmdk.float', h('div.phead', icon('search'), chip, input, h('kbd', 'esc')), list, legend))

  function setScope(sc) {
    scope = sc
    chip.hidden = !sc
    mount(chip, sc ? sc.chip : '')
    input.placeholder = sc ? sc.placeholder : 'Search tables, ops, files, runs (prefixes t o r f >)'
    index = 0
    render()
  }
  function render() {
    const q = input.value.trim()
    const pool = scope ? all.filter(e => e.group === scope.group) : all
    const hits = []
    for (const e of pool) {
      let m = match(q, e.label), hint = e.hint, hintAt = null
      if (!m && q && e.columns) {
        for (const c of e.columns) { const cm = match(q, c); if (cm) { m = { s: cm.s - 30, at: [] }; hint = 'column ' + c; hintAt = cm.at.map(i => i + 7); break } }
      }
      if (!m && q && e.words) { const wm = match(q, e.words); if (wm) m = { s: wm.s - 40, at: [] } }
      if (m) hits.push({ ...e, s: m.s, at: m.at, hint, hintAt })
    }
    const groups = new Map()
    for (const x of q ? hits.sort((a, b) => b.s - a.s) : hits) {
      if (!groups.has(x.group)) groups.set(x.group, [])
      groups.get(x.group).push(x)
    }
    // Empty query keeps a fixed group order; a query orders groups by their best hit.
    const order = [...groups.keys()].sort((a, b) => q ? groups.get(b)[0].s - groups.get(a)[0].s : ORDER.indexOf(a) - ORDER.indexOf(b))
    const cap = scope ? 300 : q ? 12 : 6
    shown = order.flatMap(g => groups.get(g).slice(0, cap))
    index = Math.min(index, Math.max(0, shown.length - 1))
    let group = null
    mount(list, shown.length ? shown.map((e, i) => [
      e.group !== group && (group = e.group) && h('div.pgroup', e.group, h('span.pal-count', groups.get(e.group).length)),
      h('div.pitem', { role: 'option', 'aria-selected': String(i === index), onPointermove: () => { if (index !== i) { index = i; paintSelection() } },
        onClick: e => choose(i, e.metaKey || e.ctrlKey) },
      e.glyph(),
      e.status && h('i.dot.' + e.status),
      h('span.pal-label', marked(e.label, e.at)),
      e.hint && h('span.pal-hint', e.hintAt ? marked(e.hint, e.hintAt) : e.hint))])
      : h('div.pal-none', scope?.group === 'Runs' && !all.some(e => e.group === 'Runs') ? 'Loading run history…' : 'No matches'))
    paintSelection()
  }
  // Hover only moves the selection; rebuilding the list would drop the pointer target.
  function paintSelection() {
    list.querySelectorAll('.pitem').forEach((el, i) => el.setAttribute('aria-selected', String(i === index)))
    list.querySelector('[aria-selected=true]')?.scrollIntoView({ block: 'nearest' })
  }
  /** Open an entry; `define` opens the definition of a table instead of its rows. */
  function choose(i, define = false) {
    const e = shown[i]
    close()
    if (define && e?.define) e.define()
    else e?.run()
  }
  // Run history loads asynchronously; refresh the entries while open.
  const refresh = () => { all = entries(); render() }
  const unsubscribe = subscribe(refresh)
  // So do the definitions in files that nothing has opened yet. A file that cannot be read says so when it is opened.
  const unread = (state.data?.files || []).filter(f => f.path.endsWith('.tlane') && !complete(f)).map(f => f.path)
  if (unread.length) ensureFiles(state.data, unread).then(() => { if (wrap.isConnected) refresh() }, () => {})
  function close() { unsubscribe(); wrap.remove(); dismiss = null }
  dismiss = close
  input.addEventListener('input', () => {
    const sc = !scope && SCOPES.find(x => x.re.test(input.value))
    if (sc) { input.value = input.value.replace(sc.re, ''); setScope(sc); return }
    index = 0
    render()
  })
  input.addEventListener('keydown', e => {
    if (e.key === 'ArrowDown') { e.preventDefault(); index = Math.min(shown.length - 1, index + 1); paintSelection() }
    else if (e.key === 'ArrowUp') { e.preventDefault(); index = Math.max(0, index - 1); paintSelection() }
    else if (e.key === 'Enter') { e.preventDefault(); choose(index, e.metaKey || e.ctrlKey) }
    else if (e.key === 'Escape') close()
    else if (e.key === 'Backspace' && scope && !input.value) { e.preventDefault(); setScope(null) }
  })
  document.body.append(wrap)
  setScope(null)
  input.focus()
}
