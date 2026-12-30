// The menu of a table card in Lineage.
import { go } from '../lib/store.js'
import { contextMenu } from '../shell/menu.js'
import { runItems } from '../shell/runpop.js'

/** Open the menu of table `card` at a point; the graph gets the focus back. */
export function cardMenu(x, y, card, graph) {
  // A loop body's binding that is not returned has no stored table.
  const inner = card.table.loop && !card.table.exports?.length, runs = runItems(card.key, card.title)
  contextMenu(x, y, [
    ...runs, ...runs.length ? ['-'] : [],
    { label: 'Open rows', disabled: inner, run: () => go.data(card.key) },
    ...card.file ? [{ label: 'Open code', run: () => go.source(card.file, card.table.range?.start.line ?? card.op?.line) }] : [],
  ], () => graph)
}
