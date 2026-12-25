// Download loaded rows as CSV, JSON Lines or JSON. Shared by the table view and SQL results.
import { h } from '../lib/h.js'
import { text } from './cells.js'

const plain = (_, v) => typeof v === 'bigint' ? v.toString() : v
const pick = (columns, row) => Object.fromEntries(columns.map(c => [c, row[c]]))
const csvCell = v => { const s = text(v); return /[",\n]/.test(s) ? '"' + s.replaceAll('"', '""') + '"' : s }

export const csv = (columns, rows) => [columns.map(csvCell).join(','), ...rows.map(r => columns.map(c => csvCell(r[c])).join(','))].join('\n')
export const jsonLines = (columns, rows) => rows.map(r => JSON.stringify(pick(columns, r), plain)).join('\n')
export const json = (columns, rows) => JSON.stringify(rows.map(r => pick(columns, r)), plain, 2)

/** Save `body` as a file through a temporary object URL. */
export function download(file, mime, body) {
  const a = h('a', { href: URL.createObjectURL(new Blob([body], { type: mime })), download: file })
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 1000)
}
