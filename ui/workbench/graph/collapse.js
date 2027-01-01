// Collapsed `fn` boxes: the cards of a call drawn as one card, which lists
// the tables that others read of it. All but `folding`, which keeps what one
// view has collapsed, is pure; view.js lays the answer out like any other model.
import { counted, rowsText } from '../lib/format.js'
import { worst } from '../modes.js'

const isFn = scope => scope.kind === 'fn'

/** What an output shows on the line of its name: its rows, else its columns or kind. */
const outputType = c => c.rows != null ? rowsText(c.rows) : c.type === 'table' ? counted(c.columns.length, 'col') : c.kind

/** Whether a card is of no table that others can read: a temporary one, a loop's own binding or an operation. */
const internal = c => c.type !== 'table' || Boolean(c.temp) || Boolean(c.table?.loop && !c.table.exports?.length)
/** The status of a box. What is internal is never stored, which says nothing of what the call returns. */
const statusOf = members => worst(members.filter(c => c.status !== 'unstored' || !internal(c)).map(c => c.status)) ?? worst(members.map(c => c.status)) ?? null

/** The one card for `members`, the cards in the box `scope`. `outputs` are those that it lists. */
function fnCard(scope, members, outputs) {
  const names = new Set()
  const unique = title => {   // a wire finds its output by name, and nested calls can name two tables the same
    let name = title
    for (let n = 2; names.has(name); n++) name = `${title} (${n})`
    names.add(name)
    return name
  }
  const { file, scopes } = members[0]
  return { id: 'f:' + scope.key, type: 'fn', kind: 'fn', key: scope.key, title: scope.label, scope, file, aliases: [],
    scopes: scopes.slice(0, scopes.findIndex(s => s.key === scope.key)), members, status: statusOf(members), opLine: false, op: null, row: null,
    columns: outputs.map((c, index) => ({ name: unique(c.title), type: outputType(c), producer: scope.key, member: c.id, index })) }
}

/**
 * `full` with one card for each outermost box whose key is in `collapsed`, and
 * `owner`: the ID of each card that went into one → that one's. What a call
 * reads ends at its card's header; what others read of it starts at that output.
 */
export function collapse(full, collapsed) {
  if (!collapsed?.size) return full
  const boxes = new Map(), owner = new Map()
  for (const card of full.cards) {
    const scope = card.scopes.find(s => isFn(s) && collapsed.has(s.key))
    if (!scope) continue
    if (!boxes.has(scope.key)) boxes.set(scope.key, { scope, members: [] })
    boxes.get(scope.key).members.push(card)
    owner.set(card.id, 'f:' + scope.key)
  }
  if (!owner.size) return full
  const leaving = new Set(), inner = new Set()   // cards that others read, and that their own box reads
  for (const { from, to, kind } of full.wires) {
    if (owner.get(from.card) !== owner.get(to.card)) leaving.add(from.card)
    else if (kind !== 'prev') inner.add(from.card)   // a loop's result is one also where its next iteration reads it
  }
  const cards = new Map(), outputs = new Map()   // each output's member → the line that it has
  for (const { scope, members } of boxes.values()) {
    const read = members.filter(c => leaving.has(c.id))
    const card = fnCard(scope, members, read.length ? read : members.filter(c => c.type === 'table' && !inner.has(c.id)))
    cards.set(card.id, card)
    for (const c of card.columns) outputs.set(c.member, c.name)
  }
  const wires = new Map()
  for (const w of full.wires) {
    const a = owner.get(w.from.card), b = owner.get(w.to.card)
    if (a && a === b) continue
    const from = a ? { card: a, column: outputs.get(w.from.card) ?? null } : w.from, to = b ? { card: b, column: null } : w.to
    const id = [from.card, from.column, to.card, to.column, ...w.kind === 'prev' ? ['prev'] : []].join('|')
    if (!wires.has(id) || w.kind === 'column') wires.set(id, { id, from, to, kind: w.kind })
  }
  // The kept cards are copies: what is wired is each model's own.
  const shown = new Map()
  for (const c of full.cards) {
    const id = owner.get(c.id) ?? c.id
    if (!shown.has(id)) shown.set(id, { ...cards.get(id) ?? c, wired: { in: new Set(), out: new Set() } })
  }
  for (const { from, to } of wires.values()) {
    shown.get(from.card)?.wired.out.add(from.column ?? '')
    shown.get(to.card)?.wired.in.add(to.column ?? '')
  }
  return { cards: [...shown.values()], wires: [...wires.values()], owner }
}

/** The keys of the outermost `fn` boxes. */
export const topFnScopes = full => new Set(full.cards.flatMap(c => c.scopes.find(isFn)?.key ?? []))
/** The collapsed boxes around a card, outermost first. */
export const enclosingCollapsed = (full, collapsed, id) =>
  (full.cards.find(c => c.id === id)?.scopes ?? []).filter(s => isFn(s) && collapsed.has(s.key)).map(s => s.key)
/** Forget the collapsed boxes that `full` no longer has. */
export function prune(full, collapsed) {
  const keys = new Set(full.cards.flatMap(c => c.scopes.filter(isFn).map(s => s.key)))
  for (const key of collapsed) if (!keys.has(key)) collapsed.delete(key)
}
/** Whether a collapsed `fn` or a card in it is what `matchesCard` looks for. */
export const fnMatches = (card, matchesCard) => matchesCard(card) || card.members.some(matchesCard)

/** Where a layout starts from: `tops` of the last one, and of a box collapsed since the top of its cards. */
export function seeded(tops, cards) {
  const out = new Map(tops)
  for (const c of cards) if (c.members && !out.has(c.id)) {
    const inside = c.members.filter(x => tops.has(x.id)).map(x => tops.get(x.id))
    if (inside.length) out.set(c.id, Math.min(...inside))
  }
  return out
}
/** Each card's top in a new layout. The cards of a collapsed box keep their order below its top, for when it opens again. */
export function topsOf(cards, pos, before) {
  const out = new Map()
  for (const c of cards) {
    const { y } = pos.get(c.id), inside = (c.members ?? []).filter(x => before.has(x.id)), first = Math.min(...inside.map(x => before.get(x.id)))
    out.set(c.id, y)
    for (const x of inside) out.set(x.id, y + before.get(x.id) - first)
  }
  return out
}

/**
 * Which boxes of one graph view are collapsed, and what comes into view when that changes.
 * `drawn` is the view's scene. `relayout()` lays its program out again, `chosen()` is the selection's card in the whole
 * model, `area()` the rectangle on screen (empty while hidden) and `center(rect, onlyIfHidden)` moves there.
 */
export function folding({ drawn, relayout, chosen, area, center }) {
  const collapsed = new Set()
  let full = null, owner = null   // the model with every box open, and the drawn card of what is in a collapsed one
  let wanted = false, target = null   // whether the selection must come out of its box, and what the next layout brings into view
  /** The drawn item that a card of the whole model is or is in. */
  const item = id => drawn.card(owner?.get(id) ?? id)

  /** Expand the boxes around a card of the whole model and center on it. Answers whether that takes a new layout. */
  function expandTo(id) {
    const keys = enclosingCollapsed(full, collapsed, id)
    for (const key of keys) collapsed.delete(key)
    if (keys.length) { target = { id, always: true }; relayout() }
    return keys.length > 0
  }
  /** Bring a new selection out of its box. One made before the box was collapsed stays in it. */
  function follow() {
    const card = wanted && chosen()
    if (!card) return false
    wanted = false
    return expandTo(card.id)
  }
  return {
    item, expandTo,
    get cards() { return full?.cards ?? [] },
    /** Whether a layout is under way that shows something else. */
    get moving() { return target != null },
    /** What to draw of `whole`. */
    model(whole) { prune(whole, collapsed); return collapse(whole, collapsed) },
    /** `whole` is drawn as `shown` now. */
    loaded(whole, shown) { full = whole; owner = shown.owner ?? null },
    get any() { return collapsed.size > 0 },
    get some() { return topFnScopes(full).size > 0 },
    /** Nothing new will be shown. */
    drop() { target = null },
    /** The selection changed: show it, also if it only comes with other data. */
    select() { wanted = true; return follow() },
    /** Collapse or expand one box. Zoom and pan stay, unless what it became is out of view. */
    toggle(key) {
      if (!collapsed.delete(key)) collapsed.add(key)
      target = { id: full.cards.find(c => c.scopes.some(s => s.key === key))?.id }
      relayout()
    },
    toggleAll() {
      const r = area(), far = c => Math.hypot(c.x + c.w / 2 - r.x - r.w / 2, c.y + c.h / 2 - r.y - r.h / 2)
      const { card } = drawn.cards.reduce((a, b) => far(b) < far(a) ? b : a)
      target = { id: (card.members?.[0] ?? card).id }   // what the view was on stays in it
      if (collapsed.size) collapsed.clear()
      else for (const key of topFnScopes(full)) collapsed.add(key)
      relayout()
    },
    /** A layout is drawn: bring what it was made for into view. */
    arrive() {
      if (follow() || !target) return
      const { id, always } = target, to = item(id), r = area()
      target = null
      if (to && r.w) center(to, !always)
    },
  }
}
