// What each page can say about itself to `tl ui state`, and do for `tl ui
// show`. A page keeps details here that are neither in the store nor in the
// URL, such as a filter or the visible rows.

/**
 * `describe(full)` answers with plain values; `loading` marks an unfinished
 * page. `open(ask)` shows one thing in it and throws when it cannot.
 * @typedef {{ describe: (full: boolean) => any, open?: (ask: any) => any }} Part
 */
/** @type {Map<string, Part>} */
const parts = new Map()

/**
 * Register a page under its key (a tab id or view name); returns its removal.
 * @param {string} key
 * @param {Part} part
 */
export function describes(key, part) {
  parts.set(key, part)
  return () => { if (parts.get(key) === part) parts.delete(key) }
}
export const partOf = key => parts.get(key)

/** At most `limit` characters, saying how many were cut. */
export const clip = (text, limit) => text.length > limit ? `${text.slice(0, limit)}… (${text.length - limit} more characters)` : text

/** A cell as text or a number; media by kind and size, never its bytes. */
export function plain(value, limit) {
  if (value && typeof value === 'object') {
    if (value.media) return `${value.mime || 'binary'}, ${value.length} bytes`
    const text = JSON.stringify(value, (_, x) => typeof x === 'bigint' ? String(x) : x)
    return text.length > limit ? clip(text, limit) : JSON.parse(text)
  }
  return typeof value === 'bigint' ? String(value) : typeof value === 'string' ? clip(value, limit) : value
}

/** A row's shown columns; `limit` bounds each value. */
export const plainRow = (row, columns, limit) => Object.fromEntries(columns.filter(c => c in row).map(c => [c, plain(row[c], limit)]))
