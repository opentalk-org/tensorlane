// Explorer: every source file of the revision (.tlane, Python, Rust) expands
// to its tables, operations, functions and types. A click opens the code at
// that line and selects the entry in every view; double click opens a table's
// rows. Which files matter comes from the compiler (`tensorlane/fileRoles`,
// shared with Changes): manifests and locks open read-only, data files open
// in the Data viewer, generated files are dimmed, and everything else waits
// behind "Show all files". In Local changes, changed files carry their status
// letter and always show.
import { tableSymbol, symbol } from '../lib/symbols.js'
import { describe, describeCard } from '../modes.js'
import { h, icon, mount, loading, failure } from '../lib/h.js'
import { fileIcon, folderIcon } from '../lib/fileicons.js'
import { state, on, select, go } from '../lib/store.js'
import { compact, bytes, tableName } from '../lib/format.js'
import { load, revisionOf, LOCAL } from '../host.js'
import { localChanges } from './changes/page.js'
import { rolesAt, listOf } from './changes/model.js'
import { editorButton } from '../lib/platform.js'
import { symbols } from './outline.js'

// Folders and files the user opened or closed against their default.
const toggled = new Set()
const ALL = 'tensorlane.explorer.all'

/** Tables first (in source order), then functions, types and actors. */
const ordered = items => [...items.filter(it => it.card || it.kind === 'op'), ...items.filter(it => !it.card && it.kind !== 'op')]

/** What an operation writes: `table` for a row producer, `table.column` for a column. */
function produces(data, n) {
  const out = []
  for (const t of data.tables) {
    if (t.row.node === n.id) out.push(tableName(t.name))
    else for (const [field, r] of Object.entries(t.producers || {})) if (r.node === n.id) out.push(`${tableName(t.name)}.${field}`)
  }
  return out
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

export function pipeline() {
  const filter = h('input.search', { placeholder: 'Filter files, tables, columns…', spellcheck: 'false', 'aria-label': 'Filter pipeline' })
  const tree = h('div.tree', { role: 'tree' })
  // The revision's file roles: path → {role, ops, bytes}, or an Error.
  let roles = null, rolesOf = null
  // Local changes only: path → its change against the head (as Changes lists them). A file that
  // cannot change results (an app, a view, a README) is no pipeline change: it stays with the
  // hidden files.
  let changed = new Map(), changedOf = null

  function render() {
    const { data, conn } = state
    if (!data) return mount(tree, conn.status === 'error' ? failure(conn.error, load) : loading())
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
    for (const path of paths) {
      const info = known.get(path) || { role: changed.get(path)?.affects === false ? 'other' : 'source' }
      if (info.role === 'other' && !all) { hidden.push(path); continue }
      const items = data.files.some(f => f.path === path) ? ordered(symbols(data, path)).filter(it =>
        match(it.name, it.card?.op?.name, ...(it.card?.columns || []).map(x => x.name))) : []
      if (!q || items.length || match(path)) groups.push({ path, items, ...info })
    }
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
   * sources. Files start closed; a filter opens every match.
   */
  function branch(dir, depth, q, all) {
    const toggle = key => () => { toggled.has(key) ? toggled.delete(key) : toggled.add(key); render() }
    const isOpen = (key, byDefault) => Boolean(q) || (byDefault ? !toggled.has(key) : toggled.has(key))
    const file = f => {
      const { path, items, role } = f
      const open = isOpen(path, false) && items.length > 0
      const change = changed.get(path), st = change?.status
      const data = role === 'data'
      return [
        // The row opens the file; only the chevron expands its symbols.
        h('div.group', { role: 'treeitem', 'aria-expanded': items.length ? String(open) : null,
          'aria-selected': String(state.tab === 'src:' + path), class: !st && (role === 'generated' || role === 'other') ? 'quiet' : '',
          title: path,
          style: `--depth: ${depth}`, onClick: () => data ? openData(f) : go.source(path) },
        items.length ? h('span.twisty', { title: open ? 'Collapse' : 'Show tables and ops', onClick: e => { e.stopPropagation(); toggle(path)() } }, icon('chevron', 'chev'))
          : h('span.twisty'),
        fileIcon(path),
        h('span.name', { class: st ? 'chg-' + st : '' }, path.split('/').pop()),
        role === 'generated' && h('span.meta', 'generated'),
        data && f.bytes != null && h('span.meta', bytes(f.bytes)),
        st && h('span.chg-st.' + st, { title: 'See the diff' + (change.affects === false ? '\nThis file cannot change results' : ''),
          onClick: e => { e.stopPropagation(); localChanges(path) } }, st), editorButton(path)),
        open && h('div.items', { style: `--depth: ${depth + 1}` },
          items.map(it => it.card ? item(it.card, path, it.line) : it.kind === 'op' ? opItem(it, path) : symbolItem(it, path)))]
    }
    return [
      ...dir.files.filter(f => f.path.endsWith('.tlane')).map(file),
      ...[...dir.dirs.values()].map(sub => {
        const key = 'dir:' + sub.path, open = isOpen(key, true)
        return [h('div.group.folder', { role: 'treeitem', 'aria-expanded': String(open),
          style: `--depth: ${depth}`, onClick: toggle(key) },
        icon('chevron', 'chev'), folderIcon(open),
        h('span.name', { class: [...changed.values()].some(f => (all || f.affects !== false) && f.path.startsWith(sub.path + '/')) ? 'chg-dir' : '' }, sub.name)),
        open && branch(sub, depth + 1, q, all)]
      }),
      ...dir.files.filter(f => !f.path.endsWith('.tlane')).map(file)]
  }

  // A click opens the code at the entry's line and selects it everywhere;
  // a double click on a table opens its rows.
  function item(c, path, line) {
    const sel = state.sel
    const selected = c.type === 'table' ? sel.table === c.key : sel.node === c.op?.id && !sel.table
    // Stored rows of the table at the head, also when the plan would recompute a column.
    const rows = c.type === 'table' ? c.rows ?? state.data.tables.find(t => t.name === c.key)?.rows : null
    // An operation card (a loop or a multi-output op) names what it writes.
    const out = c.type === 'table' ? [] : produces(state.data, c.op)
    return h('div.item', {
      role: 'treeitem', 'aria-selected': String(c.type === 'table' && state.tab === 'data' && !state.sql ? state.table === c.key : selected),
      onClick: () => { select(c.type === 'table' ? { table: c.key, node: c.row.node } : { node: c.op.id }); go.source(path, line) },
      onDblclick: () => c.type === 'table' && go.data(c.key),
    }, c.type === 'table' ? tableSymbol(c.kind) : symbol(c.kind, c.op),
    h('span.name', c.title, out.length > 0 && h('span.produces', ' → ' + out[0] + (out.length > 1 ? ` +${out.length - 1}` : ''))),
    rows != null && h('span.meta', { title: `${rows} ${rows === 1 ? 'row' : 'rows'}` }, compact(rows)), c.type === 'table' && rows != null && state.tab === 'data' && state.sql && h('button.btn.ghost.icon.open-rows.insert', { title: 'Insert into the query', onClick: e => { e.stopPropagation(); dispatchEvent(new CustomEvent('sql-insert', { detail: c.key })) }, onDblclick: e => e.stopPropagation() }, icon('plus')), c.type === 'table' && rows != null && h('button.btn.ghost.icon.open-rows', { title: 'Open rows', onClick: e => { e.stopPropagation(); go.data(c.key) }, onDblclick: e => e.stopPropagation() }, icon('table')), h('i.dot.' + (c.status || 'idle'), { title: c.type === 'table' ? describeCard(c, state.data.nodes) : describe(c.op || c, c.rows) }), editorButton(path, line))
  }
  function opItem({ name, line, node: n }, path) {
    const selected = n && state.sel.node === n.id && !state.sel.table
    const out = n ? produces(state.data, n) : []
    return h('div.item', { role: 'treeitem', 'aria-selected': String(Boolean(selected)),
      title: out.length ? `${name} → ${out.join(', ')}` : name,
      onClick: () => { if (n) select({ node: n.id }); go.source(path, line) } },
    symbol('op', n), h('span.name', name, out.length > 0 && h('span.produces', ' → ' + out[0] + (out.length > 1 ? ` +${out.length - 1}` : ''))),
    n && h('i.dot.' + (n.status || 'idle'), { title: describe(n, n.rows) }), editorButton(path, line))
  }
  function symbolItem(it, path) {
    return h('div.item', { role: 'treeitem', onClick: () => go.source(path, it.line) },
      symbol(it.kind), h('span.name', it.name), editorButton(path, it.line))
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
