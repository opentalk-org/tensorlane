// What changed, drawn on B's own pipeline: every card that differs says how
// (new, edited, recomputed, rows gained), the rest steps back. The graph
// is the Pipeline's (graph/view.js), fed with B's program instead of the shown run.
import { render } from '../../graph/view.js'
import { expand } from '../../graph/loops.js'
import { compact, count } from '../../lib/format.js'
import { moved } from './impact.js'

const WORD = { failed: ['failed', 'failed'], added: ['new', 'new'], 'first run': ['new', 'first run'], computed: ['new', 'new'],
  recomputed: ['again', 'recomputed'], recomputes: ['again', 'recomputes'], 'new rows only': ['again', 'new rows'] }
const LIVE = { failed: ['failed', 'failed'], running: ['running', 'running'], waiting: ['waiting', 'waiting'], done: ['done', 'done'], reuse: ['kept', 'reused'] }
const RANK = ['failed', 'running', 'new', 'code', 'again', 'rows', 'waiting', 'done', 'kept']

/** One operation's mark: `[kind, word]`; its own code change is the cause, so it wins over its effect. */
const opMark = op => op.status !== 'failed' && op.edited ? ['code', 'edited'] : WORD[op.status]
/** In a Run Plan the active run's word comes first, and what is reused is marked too: it is part of the plan. */
function planMark(op) {
  if (!op.live?.status) return opMark(op) ?? ['kept', 'cached']
  const [kind, word] = LIVE[op.live.status]
  return [kind, kind !== 'kept' && op.live.rows > 0 ? `${word}, ${compact(op.live.rows)}` : word]
}

/** `card → {kind, word, title} | null` for the graph of `view.after`. */
export function marks(view) {
  const planned = Boolean(view.summary)
  const ops = new Map(view.ops.filter(op => planned || moved(op) && !op.removed).map(op => [op.id, op])), tables = new Map(view.tables.map(t => [t.name, t]))
  const nodes = new Map(expand(view.after).nodes.map(n => [n.id, n]))
  const markOf = card => {
    if (card.type === 'fn') return markOfAll(card.members, markOf)
    const ids = new Set([card.op?.id, card.row?.node, ...card.columns.map(c => c.producer)].filter(Boolean))
    // A loop runs as one operation: its body's cards carry the loop's state.
    for (const id of [...ids]) for (const loop of nodes.get(id)?.loops || []) ids.add(loop.node.id)
    // A call over a union spread is one operation for each writer: its card counts the rows of them all.
    const copies = new Set([...ids].flatMap(id => nodes.get(id)?.spreadCalls ?? [])), rows = [...copies].reduce((sum, id) => sum + (ops.get(id)?.live?.rows ?? 0), 0)
    const found = [...new Set([...ids, ...copies])].map(id => ops.get(id)).filter(op => op && (!planned || op.inPlan || op.live))
      .map(op => copies.has(op.id) && op.live ? { ...op, live: { ...op.live, rows } } : op)
    const table = tables.get(card.key)
    const all = found.map(planned ? planMark : opMark).filter(Boolean)
    if (table?.changed && !all.length) all.push(table.status === 'added' ? ['new', 'new']
      : ['rows', table.columns.some(c => c.status !== 'same') ? 'columns' : 'rows changed'])
    if (!all.length) return null
    const [kind, word] = all.sort((a, b) => RANK.indexOf(a[0]) - RANK.indexOf(b[0]))[0]
    const by = table && table.rows[0] != null && table.rows[1] != null ? table.rows[1] - table.rows[0] : 0
    return { kind, word: by ? `${word}, ${by > 0 ? '+' : '−'}${count(Math.abs(by))}` : word,
      title: [...new Set(found.flatMap(op => op.reasons.length ? [`${op.name}: ${op.reasons.join(', ')}`] : []))].join('\n') }
  }
  return markOf
}
/** The mark of a collapsed `fn`: the first in rank of its cards', whose counts are their own. */
function markOfAll(cards, markOf) {
  const all = cards.map(card => ({ card, mark: markOf(card) })).filter(x => x.mark).sort((a, b) => RANK.indexOf(a.mark.kind) - RANK.indexOf(b.mark.kind))
  return all.length ? { kind: all[0].mark.kind, word: all[0].mark.word.split(', ')[0], title: all.map(({ card, mark }) => `${card.title}: ${mark.word}`).join('\n') } : null
}

/**
 * The graph element for one comparison; `selected()` is the open item and
 * `pick(item)` opens an operation's or a table's changes.
 */
export function changeMap(view, root, { selected, pick }) {
  const names = new Set(view.tables.map(t => t.name))
  const mark = marks(view)
  // Unchanged cards step back only when something else stands out.
  const dims = Boolean(view.summary) || view.ops.some(moved) || view.tables.some(t => t.changed)
  const source = { data: () => view.after, mark, dims,
    selected: () => { const s = selected(); return s?.kind === 'table' ? { table: s.id } : s?.kind === 'op' ? { node: s.id } : {} },
    pick: s => pick(names.has(s.table) ? { kind: 'table', id: s.table } : view.ops.some(o => o.id === s.node) ? { kind: 'op', id: s.node } : null) }
  const dispose = render(null, root, source)
  return { redraw: show => source.redraw(show), dispose }
}
