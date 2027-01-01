// Graph model in the Fieldgraph style: a table is a card listing its columns,
// each column with its own socket; the op that computes a column is shown on
// that column. Ops only get their own card when they feed several tables (a
// tuple op or a loop) or none. Wires connect exact columns.
import { tableName } from '../lib/format.js'
import { worst } from '../modes.js'
import { callMakes } from './loops.js'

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
/** An op card's title: the loop's binding prefix, the tables it is unpacked into, the `let` that binds it on its source line or in its `fn`, or the op name. */
function opTitle(n, feeds, lines) {
  if (n.kind === 'Loop') {
    const nested = feeds.flatMap(f => [f.title, ...f.aliases]).find(name => name.includes('.'))
    return nested ? nested.split('.')[0] : 'loop'
  }
  // `let (a, b) = op(…)`: one table for each output, as written, whatever extends them.
  const start = f => f.table.range?.start ?? { line: 0, character: 0 }, outputs = new Map()
  for (const f of [...feeds].sort((a, b) => start(a).line - start(b).line || start(a).character - start(b).character))
    if (!outputs.has(f.row.port)) outputs.set(f.row.port, f.title)
  if (outputs.size > 1) return `(${[...outputs.values()].join(', ')})`
  // On that line a `fn` body's operation, or one of a table's several, is not what the `let` names.
  const bound = n.tables?.length ? /\blet\s+([A-Za-z_]\w*)/.exec(lines(n.path)?.[n.line] || '')?.[1] : null
  return bound || n.binding || (n.name === 'Input' ? 'input' : n.name)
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
  const all = new Map()   // hovering asks for the same card again and again
  const of = id => all.get(id) ?? all.set(id, new Set([...reach(id, up), ...reach(id, down)])).get(id)
  return { inputs: id => up.get(id) ?? [], readers: id => down.get(id) ?? [], of }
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
  for (const [sig, same] of Map.groupBy(data.tables.filter(t => t.schema && t.row), t => JSON.stringify([t.row, Object.entries(t.producers || {}).sort()]))) {
    // The card is the name that has the rows; a temporary one never has. Then the one outside a loop, then the shortest.
    const rank = t => [Number(!t.stored), Number(Boolean(t.temp)), Number(Boolean(t.loop)), tableName(t.name).length]
    const [t] = same.toSorted((a, b) => rank(a).map((x, i) => x - rank(b)[i]).find(Boolean) ?? 0), title = tableName(t.name)
    tables.set(sig, { key: t.name, title, aliases: [...new Set(same.map(x => tableName(x.name)))].filter(name => name !== title),
      file: t.file, temp: t.temp, dep: t.dep, table: t, same })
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
  // One with tables on several outputs belongs to none of them: it has a card that feeds each.
  const ports = new Map()
  for (const { table: t } of tables.values()) ports.set(t.row.node, (ports.get(t.row.node) || new Set()).add(t.row.port || ''))
  const foldsInto = (t, row) => {
    const f = fills.get(t.row.node)
    if (row?.kind === 'Loop' || ports.get(t.row.node).size > 1) return false
    if (f.cards === 1 || row?.kind === 'Input') return true
    return f.own.length === 1 && f.own[0] === t.name
  }
  // An operation's own row count covers all its outputs (Live): a table of an
  // operation with several outputs shows its own stored count instead.
  // So does a loop's body while the loop runs, and a returned binding has the count of its table. One that is not stored
  // has none of a stored table that it extends, only what its own operation makes in the shown run.
  const rowsOf = (t, row, folded) => t.loops ?? row?.loops ? (t.loops ?? row.loops)[0].node.live?.active ? undefined : t.rows
    : t.stored === false && !(folded && row?.live?.active) ? undefined : ports.get(t.row.node).size > 1 ? (row?.live?.active ? undefined : t.rows) : row?.rows ?? t.rows
  // Whether a table is stored is known of itself: its operations may also fill one that is, or is not. What a loop does not return never is.
  const statusOf = (t, status) => t.loop && !t.exports?.length || t.stored === false && status === 'stored' ? 'unstored'
    : t.stored && status === 'unstored' ? 'stored' : status || null
  const cards = [], columnsOf = new Map(), opCards = new Map()
  for (const { key, title, aliases, file, temp, dep, table: t, same } of tables.values()) {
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
    const status = statusOf(t, worst([row?.status, ...columns.map(c => c.status)]))
    const card = { id: 't:' + key, type: 'table', key, title, aliases, file: file || row?.path, temp, table: t, same, dep,
      opLine: folded && kindOf(row) !== 'input',
      kind: kindOf(row), op: folded ? row : null, row: t.row, rowNode: row, rows: status === 'unstored' ? undefined : rowsOf(t, row, folded), status, columns }
    cards.push(card)
    for (const c of columns) {
      const k = portKey(c.producer, c.port) + '\u0000' + c.ordinal
      if (!columnsOf.has(k)) columnsOf.set(k, [])
      columnsOf.get(k).push([card, c])
    }
  }
  // 2. Op cards for ops not folded into exactly one table.
  const tableCards = [...cards]
  // A base and its extensions share their rows. The base is the one whose columns all come from what makes the rows.
  const sameRows = Map.groupBy(tableCards, c => portKey(c.row.node, c.row.port))
  const isBase = c => c.columns.every(x => x.producer === c.row.node)
  /** Of `cards`, the base with the most columns: a narrower view of a base is one too. */
  const widestBase = cards => cards.filter(isBase).sort((a, b) => b.columns.length - a.columns.length)[0]
  /** The table that `card` extends, or null. Where narrower views of it are bases too, the one with most of the card's columns and nothing else. */
  const baseOf = card => {
    const has = new Set(card.columns.map(x => portKey(x.producer, x.port) + '\u0000' + x.ordinal))
    const extra = c => c.columns.filter(x => !has.has(portKey(x.producer, x.port) + '\u0000' + x.ordinal)).length
    return sameRows.get(portKey(card.row.node, card.row.port)).filter(c => c !== card && isBase(c))
      .sort((a, b) => extra(a) - extra(b) || b.columns.length - a.columns.length)[0] ?? null
  }
  const folded = new Set(tableCards.filter(c => c.op).map(c => c.op.id))
  const producers = new Set(cards.flatMap(c => c.columns.map(x => x.producer)))
  for (const n of data.nodes) {
    if (folded.has(n.id)) continue
    // An extension has its rows from its base's card, which has them from here.
    const feeds = tableCards.filter(c => c.row.node === n.id && (isBase(c) || !baseOf(c)))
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
  // column, or the line of the operation in its card.
  const byId = new Map(cards.map(c => [c.id, c]))
  // A column shows on every card that inherits it (an `extend` repeats its
  // base's columns). The wire starts at the base, else at the card the producer is
  // folded into, else at one in the consumer's file, never at the consumer itself.
  // Tables that extend the rows of an operation with its own card have its columns from there, never from one another.
  const inherits = (e, consumers) => opCards.has(e.id) && consumers.length > 0
    && consumers.every(id => { const row = byId.get(id)?.row; return row?.node === e.id && (row.port || '') === (e.port || '') })
  const sourceOf = (e, file, consumers = []) => {
    const n = nodes.get(e.id)
    const fields = n?.ports?.[e.port || ''] || []
    const ordinal = e.column == null ? null : fields.findIndex(f => f.name === e.column)
    const inherited = inherits(e, consumers)
    if (ordinal != null && ordinal >= 0) {
      const hits = (columnsOf.get(portKey(e.id, e.port) + '\u0000' + ordinal) || []).filter(([c]) => !consumers.includes(c.id))
      const base = widestBase(hits.map(([c]) => c))
      const [card, col] = hits.find(([c]) => c === base) || (inherited ? [] : hits.find(([c]) => c.op?.id === e.id) || hits.find(([c]) => c.file === file) || hits[0] || [])
      if (card) return { card: card.id, column: col.name }
    }
    const rows = (sameRows.get(portKey(e.id, e.port)) ?? []).filter(c => !consumers.includes(c.id))
    if (inherited && !widestBase(rows)) return null   // the wire from the operation's card is what brings it
    const tableCard = widestBase(rows) ?? rows.find(c => c.file === file) ?? rows[0]
      ?? tableCards.find(c => c.row.node === e.id && !consumers.includes(c.id))
    if (tableCard) return { card: tableCard.id, column: e.column && tableCard.columns.some(c => c.name === e.column) ? e.column : null }
    const op = opCards.get(e.id)
    return op ? { card: op.id, column: e.column ?? null } : null
  }
  // What a whole-table reference reads: the smallest card holding every column
  // derived from it (an `extend` shares its base's row producer, so the producer
  // alone cannot tell `valid` from `calibrated`). A table with no card, as one a
  // `fn` extends and does not return, is read from its rows and from the card of
  // each column that is not among them.
  const readsOf = (e, parts, file, consumers) => {
    const holders = parts.map(p => {
      const fields = nodes.get(p.id)?.ports?.[p.port || ''] || []
      const ordinal = fields.findIndex(f => f.name === p.column)
      return new Set((columnsOf.get(portKey(p.id, p.port) + '\u0000' + ordinal) || []).map(([c]) => c.id))
    })
    const inherited = inherits(e, consumers) && parts.every(p => p.id === e.id && (p.port || '') === (e.port || ''))
    const fits = cards.filter(c => c.type === 'table' && !consumers.includes(c.id) && (!inherited || isBase(c)) && holders.every(h => h.has(c.id)))
      .sort((a, b) => Number(a.file !== file) - Number(b.file !== file) || a.columns.length - b.columns.length)
    if (parts.length && fits.length) return [{ card: fits[0].id, column: null }]
    const from = sourceOf({ ...e, column: null }, file, consumers)
    return [...from ? [{ card: from.card, column: null }] : [],
      ...parts.map(p => sourceOf(p, file, consumers)).filter(part => part && part.card !== from?.card)]
  }
  const targetsOf = n => {
    const op = opCards.get(n.id)
    if (op) return [{ card: op.id, column: op.opLine ? fnSocket(n.id) : null }]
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
    // draws one wire from the table's header (`readsOf`). `t.col` arguments are their own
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
        for (const from of readsOf(e, whole.get(e.slot), file, consumers))
          for (const to of targets) wire(from, to, from.column == null ? 'row' : 'column')
        continue
      }
      // A row or group input next to named columns of the same source adds nothing.
      if (!e.column && named.has(source(e))) continue
      const from = sourceOf(e, file, consumers)
      for (const to of targets) {
        // Every operation of an `extend` aligns with the rows it extends: one wire from the base's header to the
        // card's, whatever their number. Without a base card, what makes the rows is on the card or feeds it (below).
        const card = byId.get(to.card)
        if (e.slot === 'row' && !e.column && card.row?.node === e.id && (card.row.port || '') === (e.port || '')) {
          const base = baseOf(card)
          if (base) wire({ card: base.id, column: null }, { card: card.id, column: null }, 'row')
        } else wire(from, to, e.column ? 'column' : 'row')
      }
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
  // The calls that made a table are those of its rows or, where a `fn` extends a table from outside, of its columns. An
  // operation that other places share has the calls of one of them, so what declares the table must be the call.
  const madeBy = ({ table: t, row, columns }, depth) => [row.node, ...columns.map(x => x.producer)].map(id => nodes.get(id)?.expansion)
    .find(chain => chain?.[depth] && callMakes(chain[depth].call, t))
  for (const c of cards) {
    const n = c.type === 'table' ? c.rowNode : c.op
    const isTable = c.type === 'table', loops = (isTable ? c.table.loops : n?.loops) ?? []
    const around = loops[0]?.node.expansion ?? []
    // What takes its rows from a loop but is outside of it has nothing of the calls in there.
    const chain = isTable ? c.table.expansion ?? madeBy(c, around.length) ?? (loops.length || n?.loops ? around : n?.expansion ?? []) : n?.expansion ?? around
    const calls = chain.map((f, i) => ({ key: 'call:' + chain.slice(0, i + 1).map(x => `${x.call.file}:${x.call.range.start.line}:${x.call.range.start.character}`).join('>'),
      kind: 'fn', label: callText(f), at: f.call }))
    c.scopes = [{ key: 'file:' + (c.file || ''), kind: 'file', label: c.file || 'other' },
      // The loop whose body holds it (loops.js) is in the calls around it, and has those of its body.
      ...calls.slice(0, around.length), ...loops, ...calls.slice(around.length)]
    if (n?.kind === 'Loop') c.scopes.push({ key: 'loop:' + n.id, kind: 'loop', label: 'loop ' + loopName(n) })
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
