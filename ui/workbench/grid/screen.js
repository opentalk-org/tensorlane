// The table grid for `tl ui state` and `tl ui show`: what it shows, and
// filtering, sorting or opening a row in it from the command line.
import { sql } from '../host.js'
import { plain, plainRow } from '../lib/screen.js'
import { PAGE, SORT_LIMIT } from './view.js'

/**
 * `table()` is the grid's current query, schema and rows, `show(patch, jump)`
 * reads it again changed and `open(row, column, { trace })` opens a row's dialog, and its lineage.
 */
export function screen({ view, table, facts, show, open }) {
  const columns = () => table().schema.filter(c => !table().hidden.has(c.name)).map(c => c.name)
  function describe(full) {
    const t = table(), { total, busy } = facts(), { first, rows, cell } = view.view(), limit = full ? 2000 : 200
    const at = rows.length ? `${first + 1}-${first + rows.length} of ` : ''
    const on = rows.length ? `_pos ${rows[0]._pos}-${rows.at(-1)._pos} of ` : ''
    return { table: t.key, filter: t.filter || null, sort: t.sort && t.sort + (t.desc ? ' desc' : ''), hidden: [...t.hidden],
      columns: t.schema.filter(c => !c.name.startsWith('_') && !t.hidden.has(c.name)).map(c => `${c.name} ${c.type}`),
      in_view: t.filter ? `${at}${t.rows.length} loaded matches${t.more ? ', more below' : ''}, ${total} rows in the table` : `${t.sort ? at : on}${total ?? '?'} rows`,
      cell: cell && { column: cell.column, _pos: cell.row._pos, _id: cell.row._id, value: plain(cell.row[cell.column], limit) },
      ...(full ? { rows: rows.map(r => plainRow(r, columns(), limit)) } : {}), loading: busy }
  }
  async function positionOf(row) {
    if (/^\d+$/.test(row) && Number(row) < facts().total) return Number(row)
    const name = '"' + table().key.replaceAll('"', '""') + '"'
    const found = await sql(`SELECT _pos FROM ${name} WHERE _id = '${row.replaceAll("'", "''")}' LIMIT 1`)
    if (!found.rows.length) throw Error(`${table().key} has no row ${row}. Pass its whole _id or its _pos`)
    return found.rows[0]._pos
  }
  /** @param {{ column?: string, where: string, sort: string | null, desc: boolean, row?: string, trace?: boolean }} ask */
  async function apply({ column, where, sort, desc, row, trace = false }) {
    const names = table().schema.map(c => c.name)
    if (sort && !names.includes(sort)) throw Error(`${table().key} has no column ${sort}, it has ${names.join(', ')}`)
    if (sort && facts().total > SORT_LIMIT) throw Error(`the grid sorts tables of up to ${SORT_LIMIT} rows. Use --sql with ORDER BY and LIMIT`)
    const hidden = new Set([...table().hidden].filter(name => name !== column && name !== sort))
    const position = row == null ? null : await positionOf(row)
    const query = { filter: where, sort, desc, hidden }
    // A row of the first page keeps the rows above it; a later one starts the grid.
    let rows = await show(query, position < PAGE ? null : position), at = position == null ? 0 : rows.findIndex(r => r._pos === position)
    if (at < 0) { rows = await show(query, position); at = 0 }
    if (position != null && rows[at]?._pos !== position) throw Error(`${table().key} has no row at _pos ${position}`)
    if (rows.length && (column || position != null)) view.move(at, column ?? names.find(n => !n.startsWith('_')))
    if (position != null) open(rows[at], column ?? names.find(n => !n.startsWith('_')), { trace })
  }
  return { describe, apply }
}
