// What a card of Lineage opens: its views (lib/entity.js) by double click, Cmd/Ctrl+click and menu.
import { facets, openEntityMenu, openPlace } from '../lib/entity.js'
import { fileIcon } from '../lib/fileicons.js'
import { contextMenu } from '../shell/menu.js'

/** Where the call of a collapsed `fn` is written. */
const callOf = ({ scope: { at } }) => at && { file: at.file, line: at.range.start.line }

/** Open where a card, of a table, an operation or a `fn` call, is written in .tlane code. */
export function openCard(card) {
  if (card.type === 'fn') { const at = callOf(card); if (at) openPlace(at); return }
  const { tlane, impl } = facets({ card }), at = tlane ?? impl   // none while another branch loads
  if (at) openPlace(at)
}

/** Open the menu of `card` at a point; the graph gets the focus back. `expand` opens a collapsed `fn` box again. */
export function cardMenu(x, y, card, graph, expand) {
  if (card.type !== 'fn') return openEntityMenu(x, y, { card }, { here: 'lineage', runs: card.type === 'table', returnFocusTo: () => graph })
  const at = callOf(card)
  contextMenu(x, y, [{ label: 'Expand fn', icon: 'unfold', run: expand },
    ...at ? [{ label: 'Open call in .tlane', icon: fileIcon(at.file), hint: `${at.file}:${at.line + 1}`, run: () => openPlace(at) }] : []], () => graph)
}
