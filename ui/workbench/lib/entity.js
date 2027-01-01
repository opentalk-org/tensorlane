// The four views of anything the Workbench names: its rows, its .tlane definition, its Python or Rust
// implementation and its place in Lineage. Every surface asks here, so a click, a link and a menu lead to the same place.
// An entity is one of {card}, {table}, {table, column}, {node} (an id or a graph node), {file} and {file, line, name?}.
import { state, go } from './store.js'
import { fileIcon } from './fileicons.js'
import { callsOf, expand } from '../graph/loops.js'
import { model } from '../graph/model.js'
import { contextMenu } from '../shell/menu.js'
import { runItems } from '../shell/runpop.js'

/**
 * Lines are 0-based, as `go.source` takes them; labels show them from 1.
 * @typedef {{ file: string, line?: number, label: string }} Place
 * @typedef {{ key: string, title: string, disabled: boolean }} Rows
 * @typedef {{ rows?: { key?: string, label: string, disabled: boolean, tables?: Rows[] }, tlane?: Place & { sites?: Place[] },
 *   impl?: Place, lineage?: { sel: { table?: string, node?: string, column?: string }, label: string } }} Facets
 */

const LIMIT = 6   // tables or call sites of one operation in a menu
const isTlane = file => file.endsWith('.tlane')
/** @returns {Place} */
const place = (file, line) => ({ file, line, label: line == null ? file : `${file}:${line + 1}` })
const signature = t => JSON.stringify([t.row, Object.entries(t.producers || {}).sort()])
const push = (map, key, value) => map.has(key) ? map.get(key).push(value) : map.set(key, [value])

const indices = new WeakMap()
/** What the facets look up in one program, built once. Loop bodies are inlined, as Lineage draws them. */
function indexOf(data) {
  if (!indices.has(data)) indices.set(data, index(data))
  return indices.get(data)
}
function index(data) {
  const flat = expand(data), { cards } = model(flat)
  const nodes = new Map([...data.nodes, ...flat.nodes].map(n => [n.id, n]))
  const tables = new Map(), filled = new Map(), drawn = new Map(), defined = new Map(), inFile = new Map()
  for (const c of cards) {
    if (c.op && !drawn.has(c.op.id)) drawn.set(c.op.id, c)
    if (c.file) push(inFile, c.file, c)
    if (c.type === 'table') for (const id of new Set([c.row.node, ...c.columns.map(x => x.producer)])) push(filled, id, c)
  }
  // One card stands for every name of a table: imports and what a loop returns too.
  const bySignature = new Map(cards.filter(c => c.type === 'table').map(c => [signature(c.table), c]))
  for (const t of flat.tables) if (bySignature.has(signature(t))) tables.set(t.name, bySignature.get(signature(t)))
  for (const n of data.nodes) if (n.body) filled.set(n.id, [...new Set(data.tables.filter(t => t.row?.node === n.id).map(t => tables.get(t.name)).filter(Boolean))])
  for (const n of flat.nodes) if (n.source?.file && !isTlane(n.source.file)) push(defined, `${n.source.file}:${n.source.line - 1}`, n)
  // One call of a union spread is the call that was written, which has the card (spreads.js).
  for (const [id, to] of flat.folded ?? []) nodes.set(id, nodes.get(to))
  return { nodes, tables, filled, drawn, defined, inFile }
}

/** Where a node is written: inside a `fn` that is the statement of its body, not the call of the `fn`. */
function writtenAt(n) {
  const at = callsOf(n).at(-1)?.body
  const file = at?.file ?? n.path
  return file ? place(file, (at?.range ?? n.range)?.start.line ?? n.line ?? 0) : undefined
}
const implementation = n => n?.source?.file && !isTlane(n.source.file) ? place(n.source.file, n.source.line - 1) : undefined
/** The first place for each `key`. */
function distinct(places, key = p => p.label) {
  const first = new Map()
  for (const p of places) if (p && !first.has(key(p))) first.set(key(p), p)
  return [...first.values()]
}

/** The names of the operation defined at `line` of a Python or Rust file; a method's also of its class. */
export const definedNames = (/** @type {{ file: string, line: number }} */ { file, line }, data = state.data) => new Set(data ? (indexOf(data).defined.get(`${file}:${line}`) ?? []).flatMap(n => n.name.split('.')) : [])
/** Every place in .tlane code that calls the operation defined at `line` of a Python or Rust file. */
export const callSites = (/** @type {{ file: string, line?: number }} */ { file, line }, data = state.data) => data ? distinct((indexOf(data).defined.get(`${file}:${line}`) ?? []).map(writtenAt)) : []

/**
 * The rows of a table, under the name it is stored by: the one that is `asked` for, if it is. A temporary table and a loop's binding that is not returned are
 * never stored, others not yet, however many rows the shown run made of them. What collection withdrew opens on what is known of that.
 */
function rowsOf(c, asked = c.key) {
  const { loop, exports, stored, rows, evicted } = c.table, internal = Boolean(loop && !exports?.length)
  const key = c.same.some(t => t.name === asked && t.stored) ? asked : c.key
  return { key: exports?.length && key === c.key && !exports.includes(key) ? exports[0] : key, title: c.title,
    disabled: Boolean(c.temp) || internal || !stored && rows == null && !evicted }
}
/** The cards of the tables that the shown version has rows of, or had until they were collected. */
export const storedCards = data => data ? model(data).cards.filter(c => c.type === 'table' && !rowsOf(c).disabled) : []
/** The card in `cards` that `name` is stored under: by its own name, or by an alias that has rows. */
export const storedUnder = (cards, name) => cards.find(c => c.key === name) ?? cards.find(c => c.same?.some(t => t.name === name && (t.stored || t.rows != null)))
/** The rows of what these nodes fill, in source order; a column producer has those of its tables. */
function produced(nodes, { filled }) {
  const cards = new Set(nodes.flatMap(n => {
    const all = filled.get(n.id) ?? [], own = all.filter(c => c.row.node === n.id)
    return own.length ? own : all
  }))
  const start = c => c.table.range?.start ?? { line: 0, character: 0 }
  const tables = [...cards].sort((a, b) => start(a).line - start(b).line || start(a).character - start(b).character).map(c => rowsOf(c))
  if (tables.length > 1) return { label: `${tables.length} tables`, disabled: tables.every(t => t.disabled), tables }
  return tables[0] && { key: tables[0].key, label: tables[0].title, disabled: tables[0].disabled }
}
const atCard = (c, column) => ({ label: column ? `${c.title}.${column}` : c.title,
  sel: c.type === 'table' ? { table: c.key, node: c.row.node, ...(column ? { column } : {}) } : { node: c.op.id } })
/** A node's own card, else the column or the first table that it fills. */
function inLineage(n, { drawn, filled }) {
  if (drawn.has(n.id)) return atCard(drawn.get(n.id))
  const [c] = filled.get(n.id) ?? []
  return c && atCard(c, c.columns.find(x => x.producer === n.id && c.row.node !== n.id)?.name)
}

function ofTable(c, column, data, asked = c.key) {
  const { nodes, tables } = indexOf(data)
  c = tables.get(c.key) ?? c
  const field = c.columns.find(x => x.name === column), producer = field && nodes.get(field.producer), t = c.same.find(x => x.name === asked) ?? c.table
  const own = c.file && place(t.declaredIn ?? c.file, t.range?.start.line ?? c.op?.line ?? 0), { key, title: label, disabled } = rowsOf(c, asked)
  const extended = producer && field.producer !== c.row.node
  // A field has a line of its own where the table's code writes it; one that a `fn` made has only the table's, and
  // equal calls share one operation, which names only one of their places.
  const at = [t.fields?.[column]?.start.line].find(line => line != null && line !== t.range?.start.line)
  return { rows: { key, label, disabled }, impl: implementation(extended ? producer : c.rowNode), lineage: atCard(c, field?.name),
    tlane: field && c.file && at != null ? place(c.file, at) : extended && writtenAt(producer) || own || undefined }
}
function ofNode(n, data) {
  const ix = indexOf(data), impl = implementation(n), own = writtenAt(n)
  // This call first, then the operation's other ones.
  const sites = impl ? distinct([own, ...callSites(impl, data)]) : []
  return { rows: produced([n], ix), impl, tlane: own && { ...own, ...(sites.length > 1 ? { sites } : {}) }, lineage: inLineage(n, ix) }
}
function ofFile({ file, line, name }, data) {
  const ix = indexOf(data)
  if (isTlane(file)) {
    const cards = ix.inFile.get(file) ?? []
    // On a line it is a type, an actor or a `fn`, which is shown by the first call of it. So is a file of `fn`s alone.
    const called = cards[0] && line == null || line != null && !name ? []
      : [...ix.nodes.values()].filter(n => n.expansion?.some(f => f.body.file === file && (line == null || f.function === name)))
    return { tlane: place(file, line), lineage: line == null && cards[0] ? atCard(cards[0]) : called.map(n => inLineage(n, ix)).find(Boolean) }
  }
  // Without a line it is every operation of the file: one place for each .tlane file that calls them.
  const nodes = line != null ? ix.defined.get(`${file}:${line}`) ?? [] : [...ix.defined].filter(([at]) => at.startsWith(file + ':')).flatMap(([, all]) => all)
  const sites = line != null ? callSites({ file, line }, data) : distinct(nodes.map(writtenAt), p => p.file)
  return { rows: line != null ? produced(nodes, ix) : undefined, impl: place(file, line), lineage: nodes.length ? inLineage(nodes[0], ix) : undefined,
    tlane: sites[0] && { ...sites[0], ...(sites.length > 1 ? { sites } : {}) } }
}

/**
 * Where `entity` can be seen. What it does not have is undefined: SQL has no implementation, a type no rows.
 * @returns {Facets}
 */
export function facets(entity, data = state.data) {
  if (!data) return {}
  if (entity.file) return ofFile(entity, data)
  const { nodes, tables } = indexOf(data), card = entity.card ?? tables.get(entity.table)
  if (card?.type === 'table') return ofTable(card, entity.column, data, entity.table)
  const node = card?.op ?? (typeof entity.node === 'string' ? nodes.get(entity.node) : nodes.get(entity.node?.id) ?? entity.node)
  return node ? ofNode(node, data) : {}
}

/** Open a place in the code. */
export const openPlace = at => go.source(at.file, at.line)
/** Show an entity in Lineage; an operation that this version no longer has selects nothing there. */
export const showInLineage = (entity, data = state.data) => go.lineage(facets(entity, data).lineage?.sel ?? {})

/** The first menu items of a long list, and how many it leaves out. */
export const capped = (list, item) => [...list.slice(0, LIMIT).map(item),
  ...list.length > LIMIT ? [{ label: `…and ${list.length - LIMIT} more`, disabled: true }] : []]
const rowsItem = (label, /** @type {{ key?: string, disabled: boolean }} */ { key, disabled }) => ({ label, icon: 'table', disabled, title: key, run: () => go.data(key) })
/** The menu items that open `rows`, one for each table. */
export const rowsItems = rows => rows.tables ? capped(rows.tables, t => rowsItem(`Rows: ${t.title}`, t)) : [rowsItem('Open Rows', rows)]

/**
 * The menu of `entity`: its views, always in this order, without the one it is opened in (`here`), then ways to run it.
 * @param {any} entity @param {{ here?: 'rows' | 'tlane' | 'impl' | 'lineage', runs?: boolean, data?: any }} [options]
 */
export function entityMenuItems(entity, { here, runs = false, data = state.data } = {}) {
  const { rows, tlane, impl, lineage } = facets(entity, data), items = []
  const code = (label, glyph, at, hint = at.label) => ({ label, icon: glyph, hint, title: at.label, run: () => openPlace(at) })
  if (rows && here !== 'rows') items.push(...rowsItems(rows))
  if (tlane && here !== 'tlane') items.push(...tlane.sites ? capped(tlane.sites, at => code(`Call site: ${at.label}`, fileIcon(at.file), at, null)) : [code('Open in .tlane', fileIcon(tlane.file), tlane)])
  if (impl && here !== 'impl') items.push(code('Open implementation', 'code', impl))
  if (lineage && here !== 'lineage') items.push({ label: 'Show in Lineage', icon: 'graph', run: () => go.lineage(lineage.sel) })
  const target = rows?.key ?? (entity.file && isTlane(entity.file) && entity.line == null ? entity.file : null)
  const running = runs && target ? runItems(target) : []
  return [...items, ...items.length && running.length ? ['-'] : [], ...running]
}

/**
 * Open the menu of `entity` at a point. Answers whether it has one; without, the browser's own may open.
 * @param {number} x @param {number} y @param {any} entity
 * @param {{ here?: 'rows' | 'tlane' | 'impl' | 'lineage', runs?: boolean, data?: any, returnFocusTo?: () => HTMLElement | null }} [options]
 */
export function openEntityMenu(x, y, entity, { returnFocusTo, ...options } = {}) {
  const items = entityMenuItems(entity, options)
  if (items.length) contextMenu(x, y, items, returnFocusTo)
  return items.length > 0
}

/**
 * The `contextmenu` listener of an element that names an entity. `returnFocusTo` gets that element.
 * @param {() => any} entityOf
 * @param {{ here?: 'rows' | 'tlane' | 'impl' | 'lineage', runs?: boolean, returnFocusTo?: (el: HTMLElement) => HTMLElement | null }} [options]
 */
export const entityMenu = (entityOf, { returnFocusTo, ...options } = {}) => e => {
  const entity = entityOf(), el = e.currentTarget
  if (!entity || !openEntityMenu(e.clientX, e.clientY, entity, { ...options, returnFocusTo: () => returnFocusTo?.(el) ?? null })) return
  e.preventDefault()
  e.stopPropagation()
}
