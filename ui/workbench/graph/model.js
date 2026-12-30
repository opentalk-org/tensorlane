// Graph model in the Fieldgraph style: a table is a card listing its columns,
// each column with its own socket; the op that computes a column is shown on
// that column. Ops only get their own card when they feed several tables (a
// tuple op or a loop) or none. Wires connect exact columns.
import { tableName } from '../lib/format.js'
import { worst } from '../modes.js'

/** Display kind of an op node: input, python, sql, loop, union or scalar. */
export function kindOf(n) {
  if (!n) return 'input'
  if (n.kind === 'Input') return 'input'
  if (n.kind === 'Sql' || n.runtime === 'Sql') return 'sql'
  if (n.kind === 'Loop') return 'loop'
  if (n.kind === 'Union') return 'union'
  return n.tables?.length ? 'python' : 'scalar'
}
/** Short label of an op, e.g. `vad_segment` or `SQL`, with its shape. */
export function opLabel(n) {
  if (!n) return ''
  const kind = kindOf(n)
  if (kind === 'input') return 'input'
  if (kind === 'sql') return 'SQL'
  if (kind === 'loop') return `loop, ${n.steps ?? '?'} steps`
  return n.name
}
/** An op card's title: the loop's binding prefix, the `let` on its source line, or the op name. */
function opTitle(n, feeds, lines) {
  if (n.kind === 'Loop') {
    const nested = feeds.flatMap(f => [f.title, ...f.aliases]).find(name => name.includes('.'))
    return nested ? nested.split('.')[0] : 'loop'
  }
  const bound = /\blet\s+([A-Za-z_]\w*)/.exec(lines(n.path)?.[n.line] || '')?.[1]
  return bound || (n.name === 'Input' ? 'input' : n.name)
}
const portKey = (node, port) => node + '\u0000' + (port || '')

/** The model of one `state` response; computed once and shared by every view. */
const cache = new WeakMap()
/** The socket of a producer's line inside a card, addressed like a column. */
export const fnSocket = id => '\u00a7' + id

/** Who reads whom over `wires`: a card's `inputs`, its `readers`, and `of` it everything it is made from and everything made from it. */
export function lineage(wires) {
  const ends = (by, to) => new Map([...Map.groupBy(wires, w => w[by].card)].map(([id, all]) => [id, [...new Set(all.map(w => w[to].card))]]))
  const up = ends('to', 'from'), down = ends('from', 'to')
  const reach = (id, next) => {
    const seen = new Set([id])
    for (const at of seen) for (const other of next.get(at) ?? []) seen.add(other)
    return seen
  }
  return { inputs: id => up.get(id) ?? [], readers: id => down.get(id) ?? [], of: id => new Set([...reach(id, up), ...reach(id, down)]) }
}

export function model(data) {
  if (!cache.has(data)) cache.set(data, compute(data))
  return cache.get(data)
}
function compute(data) {
  const nodes = new Map(data.nodes.map(n => [n.id, n]))
  const texts = new Map((data.files || []).map(f => [f.path, f.text]))
  const split = new Map()
  const lines = path => split.get(path) ?? (texts.get(path) != null ? split.set(path, texts.get(path).split('\n')).get(path) : null)
  // 1. One card per distinct table; aliases (imports, loop re-exports) fold in.
  const tables = new Map()
  for (const t of data.tables) {
    if (!t.schema || !t.row) continue
    const sig = JSON.stringify([t.row, Object.entries(t.producers || {}).sort()])
    const name = tableName(t.name)
    const prev = tables.get(sig)
    if (prev) {
      if (name.length < prev.title.length) { prev.aliases.push(prev.title); prev.title = name; prev.key = t.name }
      else if (name !== prev.title && !prev.aliases.includes(name)) prev.aliases.push(name)
      continue
    }
    tables.set(sig, { key: t.name, title: name, aliases: [], file: t.file, temp: t.temp, dep: t.dep, table: t })
  }
  // A loop body's binding (loops.js) is titled by its name in the body; a
  // table it is returned as stays an alias (`metrics` for `history`).
  for (const g of tables.values()) {
    const b = g.table.binding
    if (b && g.title !== b) { if (!g.title.endsWith('.' + b)) g.aliases.unshift(g.title); g.title = b }
  }
  // An op is folded into its table's header when it fills exactly one card.
  // `extend` keeps its base's rows, so a base and its extensions share a row
  // producer; the op then belongs to the base, the one card whose columns
  // all come from it (the extensions add columns of other producers).
  const fills = new Map()
  for (const { table: t } of tables.values()) {
    const k = t.row.node
    const own = Object.values(t.producers || {}).every(p => p.node === k)
    const f = fills.get(k) || { cards: 0, own: [] }
    f.cards++
    if (own) f.own.push(t.name)
    fills.set(k, f)
  }
  const foldsInto = (t, row) => {
    const f = fills.get(t.row.node)
    if (row?.kind === 'Loop') return false
    if (f.cards === 1 || !row?.inputs?.length) return true
    return f.own.length === 1 && f.own[0] === t.name
  }
  // An operation's own row count covers all its outputs (Live): a table of an
  // operation with several outputs shows its own stored count instead.
  const ports = new Map()
  for (const { table: t } of tables.values()) ports.set(t.row.node, (ports.get(t.row.node) || new Set()).add(t.row.port || ''))
  const rowsOf = (t, row) => ports.get(t.row.node).size > 1 ? (row?.live?.active ? undefined : t.rows) : row?.rows ?? t.rows
  const cards = [], columnsOf = new Map(), opCards = new Map()
  for (const { key, title, aliases, file, temp, dep, table: t } of tables.values()) {
    const row = nodes.get(t.row.node)
    const folded = foldsInto(t, row)
    const columns = t.schema.map((f, i) => {
      const p = t.producers?.[f.name] || t.row
      const op = nodes.get(p.node)
      return { name: f.name, type: f.displayType, key: f.key, index: i,
        producer: p.node, port: p.port, ordinal: p.column,
        op: p.node !== t.row.node ? op?.name : null, status: op?.status }
    })
    // Columns grouped by producer, the row producer's first: the card shows
    // one section per producer (layout.js `lines`). Order within a group stays.
    const rank = new Map([[t.row.node, 0]])
    for (const c of columns) if (!rank.has(c.producer)) rank.set(c.producer, rank.size)
    columns.sort((a, b) => rank.get(a.producer) - rank.get(b.producer) || a.index - b.index)
    const card = { id: 't:' + key, type: 'table', key, title, aliases, file: file || row?.path, temp, table: t, dep,
      opLine: folded && kindOf(row) !== 'input',
      kind: kindOf(row), op: folded ? row : null, row: t.row, rowNode: row, rows: rowsOf(t, row),
      status: worst([row?.status, ...columns.map(c => c.status)]) || null, columns }
    cards.push(card)
    for (const c of columns) {
      const k = portKey(c.producer, c.port) + '\u0000' + c.ordinal
      if (!columnsOf.has(k)) columnsOf.set(k, [])
      columnsOf.get(k).push([card, c])
    }
  }
  // 2. Op cards for ops not folded into exactly one table.
  const tableCards = [...cards]
  const folded = new Set(tableCards.filter(c => c.op).map(c => c.op.id))
  const producers = new Set(cards.flatMap(c => c.columns.map(x => x.producer)))
  for (const n of data.nodes) {
    if (folded.has(n.id)) continue
    const feeds = tableCards.filter(c => c.row.node === n.id)
    const isColumnOp = !feeds.length && producers.has(n.id)
    if (isColumnOp) continue
    if (!n.path && !n.inputs.length && !feeds.length) continue   // unreferenced placeholder
    const outputs = Object.entries(n.ports || {}).map(([port, fields]) => ({ port, fields }))
    // An op in a fn body has no path of its own: it sits in the file of its outermost call.
    const card = { id: 'o:' + n.id, type: 'op', key: n.id, title: opTitle(n, feeds, lines), opLine: true,
      file: n.path ?? n.expansion?.[0]?.call.file, kind: kindOf(n), op: n, rows: n.rows, status: n.status || null, feeds,
      // An op filling tables lists one output per table it fills: the table
      // and its port (a record type of a `A | B` yield), wired to that table.
      columns: feeds.length
        ? feeds.map((t, i) => ({ name: t.title, type: t.row.port || 'rows', producer: n.id, port: t.row.port, feed: t.id, index: i }))
        : outputs.flatMap(o => o.fields.map((f, i) => ({ name: f.name, type: f.displayType,
          producer: n.id, port: o.port, ordinal: i, index: i }))) }
    cards.push(card)
    opCards.set(n.id, card)
  }

  // 3. Wires. A source resolves to the card column holding the producer's
  // output (preferring the consumer's file); a target is the consuming
  // column, or the card header for row producers and op cards.
  const byId = new Map(cards.map(c => [c.id, c]))
  // A column shows on every card that inherits it (an `extend` repeats its
  // base's columns). The wire starts at the card the producer is folded into
  // (the base), else one in the consumer's file, never at the consumer itself.
  const sourceOf = (e, file, consumers = []) => {
    const n = nodes.get(e.id)
    const fields = n?.ports?.[e.port || ''] || []
    const ordinal = e.column == null ? null : fields.findIndex(f => f.name === e.column)
    if (ordinal != null && ordinal >= 0) {
      const hits = (columnsOf.get(portKey(e.id, e.port) + '\u0000' + ordinal) || []).filter(([c]) => !consumers.includes(c.id))
      // An op with no inputs folds into every card it fills, a base and its
      // extensions alike; the base is the one whose columns are all its own.
      const own = ([c]) => c.op?.id === e.id && c.columns.every(x => x.producer === e.id)
      const [card, col] = hits.find(own) || hits.find(([c]) => c.op?.id === e.id) || hits.find(([c]) => c.file === file) || hits[0] || []
      if (card) return { card: card.id, column: col.name }
    }
    const tableCard = cards.find(c => c.type === 'table' && c.row.node === e.id && (c.row.port || '') === (e.port || ''))
      || cards.find(c => c.row?.node === e.id)
    if (tableCard) return { card: tableCard.id, column: e.column && tableCard.columns.some(c => c.name === e.column) ? e.column : null }
    const op = opCards.get(e.id)
    return op ? { card: op.id, column: e.column ?? null } : null
  }
  // The card a whole-table reference reads: the smallest card holding every
  // column derived from it (an `extend` shares its base's row producer, so
  // the producer alone cannot tell `valid` from `calibrated`).
  const tableOf = (e, parts, file, consumers) => {
    const holders = parts.map(p => {
      const fields = nodes.get(p.id)?.ports?.[p.port || ''] || []
      const ordinal = fields.findIndex(f => f.name === p.column)
      return new Set((columnsOf.get(portKey(p.id, p.port) + '\u0000' + ordinal) || []).map(([c]) => c.id))
    })
    const fits = cards.filter(c => c.type === 'table' && !consumers.includes(c.id) && holders.every(h => h.has(c.id)))
      .sort((a, b) => Number(a.file !== file) - Number(b.file !== file) || a.columns.length - b.columns.length)
    if (parts.length && fits.length) return { card: fits[0].id, column: null }
    const from = sourceOf({ ...e, column: null }, file, consumers)
    return from && { card: from.card, column: null }
  }
  const targetsOf = n => {
    const op = opCards.get(n.id)
    if (op) return [{ card: op.id, column: null }]
    const out = []
    // A producer's inputs land on its own line in the card: the op line of
    // the row producer, the section of a column producer (layout.js `lines`).
    for (const card of tableCards) {
      if (card.op?.id === n.id) out.push({ card: card.id, column: card.opLine ? fnSocket(n.id) : null })
      else if (card.columns.some(c => c.producer === n.id) && card.row.node !== n.id) out.push({ card: card.id, column: fnSocket(n.id) })
    }
    return out
  }
  const wires = new Map()
  const wire = (from, to, kind) => {
    if (!from || from.card === to.card) return
    const id = [from.card, from.column, to.card, to.column].join('|')
    const prev = wires.get(id)
    if (!prev || kind === 'column') wires.set(id, { id, from, to, kind })
  }
  for (const n of data.nodes) {
    const targets = targetsOf(n)
    if (!targets.length) continue
    const file = byId.get(targets[0].card)?.file
    const consumers = targets.map(t => t.card)
    // A whole-table reference (`${t}`, `...t`, `[a, b]`) is slot `X` with no
    // column; the columns the compiler derived from it are slots `X.k`. It
    // draws one wire from the table's header. `t.col` arguments are their own
    // slots and draw from the column.
    const source = e => e.id + '/' + (e.port || '')
    const whole = new Map(n.inputs.filter(e => e.column == null && e.slot && e.slot !== 'row').map(e => [e.slot, []]))
    for (const e of n.inputs) {
      const head = e.slot?.split('.')[0]
      if (e.slot?.includes('.') && whole.has(head)) whole.get(head).push(e)
    }
    // A whole-table slot whose table also feeds other slots by column (a
    // grouping domain next to a record argument, `f(t group by t.k)`) is not
    // one header wire: its own columns (the key) draw like the rest, and the
    // table-level input itself adds nothing.
    for (const [slot] of whole) {
      const own = n.inputs.find(e => e.slot === slot)
      const elsewhere = n.inputs.some(e => e.column && source(e) === source(own) && e.slot?.split('.')[0] !== slot)
      if (elsewhere) whole.delete(slot)
    }
    const named = new Set(n.inputs.filter(e => e.column).map(source))
    for (const e of n.inputs) {
      if (e.slot?.includes('.') && whole.has(e.slot.split('.')[0])) continue   // part of its table's wire
      if (whole.has(e.slot)) {
        const from = tableOf(e, whole.get(e.slot), file, consumers)
        for (const to of targets) wire(from, to, 'row')
        continue
      }
      // A row or group input next to named columns of the same source adds nothing.
      if (!e.column && named.has(source(e))) continue
      const from = sourceOf(e, file, consumers)
      for (const to of targets) wire(from, to, e.column ? 'column' : 'row')
    }
  }
  for (const op of opCards.values()) for (const t of op.feeds) wire({ card: op.id, column: t.title }, { card: t.id, column: null }, 'feed')
  // Scopes a card sits in, outermost first: its file, each fn call that
  // made its producer (the compiler's expansion chain), and a loop that
  // produces it. The layout boxes each scope like a file (layout.js `place`).
  const callText = f => {
    const r = f.call.range, line = lines(f.call.file)?.[r.start.line] ?? ''
    const text = r.start.line === r.end.line ? line.slice(r.start.character, r.end.character) : ''
    // The recorded range is the whole calling statement; the label is the call.
    const at = text.indexOf(f.function + '(')
    return at >= 0 ? text.slice(at).trim() : f.function + '(…)'
  }
  for (const c of cards) {
    const n = c.type === 'table' ? c.rowNode : c.op
    const chain = n?.expansion || []
    c.scopes = [{ key: 'file:' + (c.file || ''), kind: 'file', label: c.file || 'other' },
      ...chain.map((f, i) => ({ key: 'call:' + chain.slice(0, i + 1).map(x => `${x.call.file}:${x.call.range.start.line}:${x.call.range.start.character}`).join('>'),
        kind: 'fn', label: callText(f), at: f.call }))]
    if (n?.kind === 'Loop') c.scopes.push({ key: 'loop:' + n.id, kind: 'loop', label: 'loop ' + loopName(n) })
    c.scopes.push(...n?.loops || [])   // the loops whose body holds it (loops.js)
    // A table from a dependency sits in a box of its own, `@alias rev`,
    // around its upstream file. It is a top scope like a file, so the
    // layout's one-file rule (layout.js `place`) never removes it.
    const dep = c.dep ?? (c.file?.startsWith('@') ? c.file.slice(1).split('/')[0] : null)
    if (dep) {
      const pin = data.deps?.[dep]
      c.scopes.unshift({ key: 'dep:' + dep, kind: 'dep', alias: dep, sha: pin?.sha ?? null,
        label: '@' + dep + (pin ? ' ' + pin.rev : '') })
    }
  }
  // A read of a loop binding's previous iteration (loops.js), from that
  // binding's header; added after merging so it stays a wire of its own.
  for (const p of data.previous || []) {
    const from = sourceOf({ id: p.id, port: p.port }, null), reader = nodes.get(p.reader)
    for (const to of from && reader ? targetsOf(reader) : []) {
      const id = [from.card, null, to.card, to.column, 'prev'].join('|')
      wires.set(id, { id, from: { card: from.card, column: null }, to, kind: 'prev' })
    }
  }
  // Sockets a wire uses ('' is the header socket); the rest are drawn faint.
  for (const c of cards) c.wired = { in: new Set(), out: new Set() }
  for (const w of wires.values()) {
    byId.get(w.from.card)?.wired.out.add(w.from.column ?? '')
    byId.get(w.to.card)?.wired.in.add(w.to.column ?? '')
  }
  return { cards, wires: [...wires.values()] }
}

/**
 * A loop's label: its binding when named (`rl`, whose results are `rl.ckpts`,
 * …), else the names it was unpacked into: `(rollouts, ckpts)`.
 */
function loopName(n) {
  const names = (n.tables || []).map(t => t.split(':').at(-1))
  return names.find(x => !x.includes('.') && names.some(y => y.startsWith(x + '.')))
    ?? (names.length ? `(${names.join(', ')})` : n.name)
}
