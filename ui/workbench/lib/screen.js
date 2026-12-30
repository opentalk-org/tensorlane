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

// Whoever reads the screen may do less than the person at it, who may just have made a token.
// A token is known by its form anywhere, also behind other letters and when the page itself cut it short.
export const HIDDEN = '(hidden)'
const TOKEN = /tl_(?:[A-Za-z0-9_-]{8,}|[A-Za-z0-9_-]*(?=…))/g
/** `value` without tokens, in its texts and in the names of its fields. */
export const redacted = value => typeof value === 'string' ? value.replace(TOKEN, HIDDEN) : Array.isArray(value) ? value.map(redacted)
  : value && typeof value === 'object' ? Object.fromEntries(Object.entries(value).map(([name, one]) => [redacted(name), redacted(one)])) : value

/** At most `limit` characters, saying how many were cut. A token is hidden first: the start of one is no longer known as one. */
export function clip(given, limit) {
  const text = redacted(given)
  return text.length > limit ? `${text.slice(0, limit)}… (${text.length - limit} more characters)` : text
}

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
