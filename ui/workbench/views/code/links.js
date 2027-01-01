// What a line of code leads to: the entity its menu is about and, in Python and Rust, the places in
// .tlane that call the operation it defines.
import { h } from '../../lib/h.js'
import { callSites, capped, definedNames, facets, openPlace, rowsItems } from '../../lib/entity.js'
import { go } from '../../lib/store.js'
import { menu } from '../../shell/menu.js'
import { caretAt } from './text.js'

/** The name around `offset` of `text`. */
const wordIn = (text, offset) => /\w*$/.exec(text.slice(0, offset))[0] + /^\w*/.exec(text.slice(offset))[0]
/** Whether that is the operation defined on this line of a Python or Rust file, not one of its parameters or types. */
export const namesOperation = (path, line, text, offset) => definedNames({ file: path, line }).has(wordIn(text, offset))

/** The name under the pointer, if any. */
function wordAt(e) {
  const caret = e.target.closest('.tx') && caretAt(e.clientX, e.clientY)
  if (!caret) return ''
  const [node, offset] = /** @type {[Node, number]} */ (caret)
  return node.nodeType === Node.TEXT_NODE ? wordIn(node.textContent, offset) : ''
}

/**
 * The entity (lib/entity.js) under a pointer event in the file `path`, or null. `anchors` are its bindings and
 * `columns` its columns by line; `cards` the tables by key.
 */
export function entityAt(e, path, { anchors, columns, cards }) {
  const ln = e.target.closest('.ln'), badge = e.target.closest('.eol-item')
  if (!ln) return null
  // A line of an opened call (expand.js) is another function's: its badge knows the operation of this call.
  if (ln.dataset.path) {
    const { key, node, column } = (badge ?? ln.querySelector('.eol-item'))?.dataset ?? {}
    return column ? { table: key, column } : node ? { node } : null
  }
  const line = Number(ln.dataset.line), here = anchors.get(line), column = columns.get(line)
  if (badge && !column && cards.has(badge.dataset.key)) return { table: badge.dataset.key }
  if (!path.endsWith('.tlane')) return here ? { file: path, line } : null
  if (column) return { table: column.table, column: column.column }   // `columns` has no line that binds a table
  if (!here) return null
  // A statement can bind several tables: the one that is pointed at, else all that its operation fills.
  const bound = here.filter(a => a.card.type === 'table'), word = bound.length > 1 && wordAt(e)
  const named = bound.find(a => (a.name ?? a.card.title) === word)
  if (!named && bound.length !== 1 && here.every(a => a.node.id === here[0].node.id)) return { node: here[0].node.id }
  const pick = named ?? bound[0]
  return pick ? { table: pick.key } : { node: here[0].node.id }
}

/** The rows that an end-of-line badge opens: those of the table `key`, else of what its operation fills. None that are never stored. */
export function badgeRows(key, node) {
  const { rows = facets({ node }).rows } = facets({ table: key })
  return rows && !rows.disabled ? rows : null
}
/** Open them; several tables open a menu to pick from. */
export function openRows(badge) {
  const rows = badgeRows(badge.dataset.key, badge.dataset.node)
  if (!rows) return
  if (rows.tables) menu(badge, rowsItems(rows))
  else go.data(rows.key)
}

/** After an operation's definition: where .tlane calls it. Several places open a menu to pick from. */
export function callSiteChip(path, line) {
  const sites = callSites({ file: path, line })
  if (!sites.length) return null
  const pick = e => sites.length === 1 ? openPlace(sites[0])
    : menu(e.currentTarget, capped(sites, at => ({ label: at.label, icon: 'link', run: () => openPlace(at) })))
  return h('button.call-sites', { title: sites.map(at => at.label).join('\n'), onClick: pick },
    '← ', sites.length === 1 ? sites[0].label : `${sites.length} call sites`)
}
