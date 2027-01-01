// Explorer: every source file of the revision (.tlane, Python, Rust) expands
// to its tables, operations, functions and types. A click opens the code at
// that line and selects the entry in every view, Cmd/Ctrl+click a table's rows;
// the menu has every view of an entry (lib/entity.js). Which files matter comes from the compiler (`tensorlane/fileRoles`,
// shared with Changes): manifests and locks open read-only, data files open
// in the Data viewer, generated files are dimmed, and everything else waits
// behind "Show all files". In Local changes, changed files carry their status
// letter and always show.
import { tableSymbol, symbol } from '../lib/symbols.js'
import { describe, describeCard, worst } from '../modes.js'
import { expand } from '../graph/loops.js'
import { h, icon, mount, loading, failure } from '../lib/h.js'
import { fileIcon, folderIcon } from '../lib/fileicons.js'
import { state, on, select, go } from '../lib/store.js'
import { compact, bytes, tableName } from '../lib/format.js'
import { load, revisionOf, LOCAL } from '../host.js'
import { localChanges } from './changes/page.js'
import { rolesAt, listOf } from './changes/model.js'
import { openRunPlan } from './changes/plan.js'
import { editorButton } from '../lib/platform.js'
import { symbols } from './outline.js'
import { complete, ensureFiles } from '../program.js'
import { entityMenu, facets, showInLineage } from '../lib/entity.js'
import { canRun } from '../shell/runactions.js'
import { targets } from '../shell/runtarget.js'

// Folders and files of the shown project that the user opened (true) or closed (false), whatever their default is by now.
/** @type {Map<string, boolean>} */
const chosen = new Map()
let chosenIn = null
const ALL = 'tensorlane.explorer.all'
// With more sources than this, folders start closed.
const MANY = 40

/** Tables first (in source order), then functions, types and actors. */
const ordered = items => [...items.filter(it => it.card || it.kind === 'op'), ...items.filter(it => !it.card && it.kind !== 'op')]

/** What operations write: `table` for a row producer, `table.column` for a column. A loop's binding that is not returned has only its name there. */
function produces(data, nodes) {
  const out = new Set(), ids = new Set(nodes.map(n => n.id))
  for (const t of data.tables) {
    const name = t.exports?.length ? tableName(t.name) : t.binding ?? tableName(t.name)
    if (ids.has(t.row.node)) out.add(name)
    else for (const [field, r] of Object.entries(t.producers || {})) if (ids.has(r.node)) out.add(`${name}.${field}`)
  }
  return [...out]
}

/** Files grouped into a folder tree by their path segments. */
function folders(groups) {
  const root = { dirs: new Map(), files: [] }
  for (const g of groups) {
    const parts = g.path.split('/')
    let dir = root
    for (let i = 0; i < parts.length - 1; i++) {
      if (!dir.dirs.has(parts[i])) dir.dirs.set(parts[i], { name: parts[i], path: parts.slice(0, i + 1).join('/'), dirs: new Map(), files: [] })
      dir = dir.dirs.get(parts[i])
    }
    dir.files.push(g)
  }
  return root
}

/** Runs `target` with one click, from its row. */
const runButton = target => h('button.tree-run', { title: `Plan and run ${target}`, 'aria-label': `Plan and run ${target}`,
  onClick: e => { e.stopPropagation(); openRunPlan(target) } }, icon('play'))
/** A button of a row that shows under the pointer. */
const rowButton = (glyph, title, act, cls = '') => h('button.btn.ghost.icon.open-rows', { class: cls, title, onClick: e => { e.stopPropagation(); act() } }, icon(glyph))
const lineageButton = entity => rowButton('graph', 'Show in Lineage', () => showInLineage(entity))
const rowMenu = entity => entityMenu(() => entity, { runs: true })
/** Files whose code has views of its own. */
const isCode = path => /\.(tlane|py|rs)$/.test(path)

export function pipeline() {
  const filter = h('input.search', { placeholder: 'Filter files, tables, columns…', spellcheck: 'false', 'aria-label': 'Filter pipeline' })
  const tree = h('div.tree', { role: 'tree' })
  // The revision's file roles: path → {role, ops, bytes}, or an Error.
  let roles = null, rolesOf = null
  // Local changes only: path → its change against the head (as Changes lists them). A file that
  // cannot change results (an app, a view, a README) is no pipeline change: it stays with the
  // hidden files.
  let changed = new Map(), changedOf = null
  let runs = new Set()   // what the shown code can run

  /** Read what the graph does not say of these pipeline files: their types, functions and actors. */
  function outline(data, paths) {
    const unread = data.files.filter(f => paths.has(f.path) && f.path.endsWith('.tlane') && !complete(f)).map(f => f.path)
    if (unread.length) ensureFiles(data, unread).then(() => { if (state.data?.files === data.files) render() }, () => {})
  }

  function render() {
    const { data, conn } = state
    if (!data) return mount(tree, conn.status === 'error' ? failure(conn.error, load) : loading())
    if (chosenIn !== data.project) { chosenIn = data.project; chosen.clear() }
    const rev = revisionOf(data)
    if (rolesOf !== rev) {
      rolesOf = rev; roles = null
      rolesAt(rev).then(r => { if (rolesOf === rev) { roles = r; render() } },
        e => { if (rolesOf === rev) { roles = e; render() } })
    }
    const local = rev === LOCAL ? `${data.head} ${state.local?.fingerprint}` : null
    if (changedOf !== local) {
      changedOf = local; changed = new Map()
      if (local) listOf(data.head, LOCAL).then(r => {
        if (changedOf === local) { changed = new Map(r.files.filter(f => f.status !== 'D').map(f => [f.path, f])); render() }
      }, () => {})
    }
    const q = filter.value.trim().toLowerCase()
    const match = (...names) => !q || names.some(x => x?.toLowerCase().includes(q))
    const all = localStorage.getItem(ALL) === 'on'
    const known = roles instanceof Map ? roles : new Map()
    const paths = new Set([...data.files.map(f => f.path), ...known.keys(), ...changed.keys()])
    const groups = [], hidden = []
    runs = new Set(canRun() ? Object.values(targets(data)).flat() : [])
    for (const path of paths) {
      const info = known.get(path) || { role: changed.get(path)?.affects === false ? 'other' : 'source' }
      if (info.role === 'other' && !all) { hidden.push(path); continue }
      const items = data.files.some(f => f.path === path) ? ordered(symbols(data, path)).filter(it =>
        match(it.name, it.card?.op?.name, ...(it.card?.columns || []).map(x => x.name))) : []
      if (!q || items.length || match(path)) groups.push({ path, items, ...info })
    }
    // A filter also finds what files declare, so it needs all of them.
    outline(data, q ? paths : new Set([...paths].filter(path => chosen.get(path))))
    mount(tree, branch(folders(groups), 0, q, all),
      roles instanceof Error && h('div.empty', { title: roles.message }, 'File roles unavailable: only sources are listed'))
    mount(extra, (hidden.length > 0 || all) && h('button.btn.ghost.icon.tree-all', { 'aria-pressed': String(all),
      title: all ? 'Hide files that cannot change results' : `Show ${hidden.length} more ${hidden.length === 1 ? 'file' : 'files'} that cannot change results`,
      onClick: () => { localStorage.setItem(ALL, all ? 'off' : 'on'); render() } }, icon('folder')))
    if (!groups.length) mount(tree, h('div.empty', 'No match'))
    tree.querySelector('[aria-selected=true]')?.scrollIntoView({ block: 'nearest' })
  }

  /** A data file opens the first table its input writes. */
  function openData(file) {
    const table = (file.ops || []).flatMap(id => state.data.nodes.find(n => n.id === id)?.tables || [])[0]
    if (table) go.data(table)
  }

  /**
   * One folder level, pipeline first: .tlane files, then folders, then other
   * sources. Files start closed, and folders of a large project; a filter opens every match.
   */
  function branch(dir, depth, q, all) {
    const isOpen = (key, byDefault) => Boolean(q) || (chosen.get(key) ?? byDefault)
    // A filter holds every match open, so a click then would change what nobody sees.
    const toggle = (key, open) => { if (!q) { chosen.set(key, !open); render() } }
    const file = f => {
      const { path, items, role } = f
      const opens = items.length > 0 || state.data.files.some(f => f.path === path && path.endsWith('.tlane') && !complete(f))
      const open = isOpen(path, false) && opens
      const change = changed.get(path), st = change?.status
      const data = role === 'data'
      return [
        // The row opens the file; only the chevron expands its symbols.
        h('div.group', { role: 'treeitem', 'aria-expanded': opens ? String(open) : null,
          'aria-selected': String(state.tab === 'src:' + path), class: !st && (role === 'generated' || role === 'other') ? 'quiet' : '',
          title: path,
          style: `--depth: ${depth}`, onClick: () => data ? openData(f) : go.source(path),
          onContextmenu: isCode(path) ? rowMenu({ file: path }) : null },
        opens ? h('span.twisty', { title: open ? 'Collapse' : 'Show tables and ops', onClick: e => { e.stopPropagation(); toggle(path, open) } }, icon('chevron', 'chev'))
          : h('span.twisty'),
        fileIcon(path),
        h('span.name', { class: st ? 'chg-' + st : '' }, path.split('/').pop()),
        role === 'generated' && h('span.meta', 'generated'),
        data && f.bytes != null && h('span.meta', bytes(f.bytes)),
        runs.has(path) && runButton(path),
        st && h('span.chg-st.' + st, { title: 'See the diff' + (change.affects === false ? '\nThis file cannot change results' : ''),
          onClick: e => { e.stopPropagation(); localChanges(path) } }, st), editorButton(path)),
        open && h('div.items', { style: `--depth: ${depth + 1}` },
          items.map(it => it.card ? item(it.card, path, it.line, it.name) : it.kind === 'op' ? opItem(it, path) : symbolItem(it, path)))]
    }
    return [
      ...dir.files.filter(f => f.path.endsWith('.tlane')).map(file),
      ...[...dir.dirs.values()].map(sub => {
        const key = 'dir:' + sub.path, open = isOpen(key, state.data.files.length <= MANY)
        return [h('div.group.folder', { role: 'treeitem', 'aria-expanded': String(open),
          style: `--depth: ${depth}`, onClick: () => toggle(key, open) },
        icon('chevron', 'chev'), folderIcon(open),
        h('span.name', { class: [...changed.values()].some(f => (all || f.affects !== false) && f.path.startsWith(sub.path + '/')) ? 'chg-dir' : '' }, sub.name)),
        open && branch(sub, depth + 1, q, all)]
      }),
      ...dir.files.filter(f => !f.path.endsWith('.tlane')).map(file)]
  }

  // A click opens the code at the entry's line and selects it everywhere; with Cmd/Ctrl it opens a table's rows.
  function item(c, path, line, name) {
    const sel = state.sel, isTable = c.type === 'table', entity = { card: c }
    const selected = c.type === 'table' ? sel.table === c.key : sel.node === c.op?.id && !sel.table
    const { rows: kept, tlane } = isTable ? facets(entity) : {}, opens = kept && !kept.disabled
    // Stored rows of the table at the head, also when the plan would recompute a column.
    const rows = opens ? c.rows ?? c.table.rows : null
    // The code of what a loop returns is its binding in the loop's body, as every menu has it.
    const at = c.kind === 'loop' ? tlane ?? { file: path, line } : { file: path, line }
    // An operation card (a loop or a multi-output op) names what it writes.
    const out = isTable ? [] : produces(state.data, [c.op])
    return h('div.item', {
      role: 'treeitem', 'aria-selected': String(c.type === 'table' && state.tab === 'data' && !state.sql ? state.table === c.key : selected),
      onClick: e => {
        select(isTable ? { table: c.key, node: c.row.node } : { node: c.op.id })
        if (opens && (e.metaKey || e.ctrlKey)) go.data(kept.key)
        else go.source(at.file, at.line)
      },
      onContextmenu: rowMenu(entity),
    }, c.type === 'table' ? tableSymbol(c.kind) : symbol(c.kind, c.op),
    h('span.name', name, out.length > 0 && h('span.produces', ' → ' + out[0] + (out.length > 1 ? ` +${out.length - 1}` : ''))),
    rows != null && h('span.meta', { title: `${rows} ${rows === 1 ? 'row' : 'rows'}` }, compact(rows)),
    isTable && runs.has(c.key) && name === c.title && runButton(c.key),
    rows != null && state.tab === 'data' && state.sql && rowButton('plus', 'Insert into the query', () => dispatchEvent(new CustomEvent('sql-insert', { detail: c.key })), 'insert'),
    opens && rowButton('table', 'Open rows', () => go.data(kept.key)), lineageButton(entity),
    h('i.dot.' + (c.status || 'idle'), { title: c.type === 'table' ? describeCard(c, expand(state.data).nodes) : describe(c.op || c, c.rows) }), editorButton(at.file, at.line))
  }
  function opItem({ name, line, nodes }, path) {
    const [n] = nodes, selected = nodes.some(x => state.sel.node === x.id) && !state.sel.table
    // Of several calls the mark is the one that says most.
    const status = worst(nodes.map(x => x.status)), marked = nodes.find(x => x.status === status) ?? n
    const out = produces(expand(state.data), nodes), entity = { file: path, line }
    return h('div.item', { role: 'treeitem', 'aria-selected': String(selected), onContextmenu: rowMenu(entity),
      title: out.length ? `${name} → ${out.join(', ')}` : name,
      onClick: () => { if (n) select({ node: n.id }); go.source(path, line) } },
    symbol('op', n), h('span.name', name, out.length > 0 && h('span.produces', ' → ' + out[0] + (out.length > 1 ? ` +${out.length - 1}` : ''))),
    facets(entity).lineage && lineageButton(entity), n && h('i.dot.' + (status || 'idle'), { title: describe(marked, marked.rows) }), editorButton(path, line))
  }
  function symbolItem(it, path) {
    const entity = { file: path, line: it.line, name: it.name }
    return h('div.item', { role: 'treeitem', onClick: () => go.source(path, it.line), onContextmenu: rowMenu(entity) },
      symbol(it.kind), h('span.name', it.name), facets(entity).lineage && lineageButton(entity), editorButton(path, it.line))
  }

  const extra = h('span.tree-extra')   // the button that lists every file
  filter.addEventListener('input', render)
  on(['data', 'sel', 'conn', 'tab', 'table', 'sql', 'local'], render)
  render()
  const nav = h('div.side-nav')
  const links = [['lineage', 'graph', 'Lineage', () => go.tab('lineage')], ['views', 'external', 'Views', () => go.tab('views')], ['apps', 'apps', 'Apps', () => go.tab('apps')]]
  const renderNav = () => {
    const at = state.tab
    mount(nav, links.map(([id, ic, name, open]) => h('button.side-link', { class: at === id ? 'active' : '', 'data-open': id, onClick: open }, icon(ic), name)))
  }
  on(['tab'], renderNav)
  renderNav()
  return h('section.side-section.outline-pane', h('div.side-top', h('label.side-filter', icon('search'), filter), extra), h('div.tree-scroll', tree), nav)
}
