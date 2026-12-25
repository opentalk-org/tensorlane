// The text of each query tab, kept for this browser tab so a reload restores it.
const KEY = 'tensorlane.queries.' + (new URLSearchParams(location.search).get('project') || '')
const kept = (() => { try { return JSON.parse(sessionStorage.getItem(KEY)) || {} } catch { return {} } })()
const texts = kept.texts || {}, origins = kept.origins || {}
const save = () => sessionStorage.setItem(KEY, JSON.stringify({ texts, origins }))
export const textOf = id => texts[id]
export const keep = (id, text) => { texts[id] = text; save() }
export const forget = id => { delete texts[id]; delete origins[id]; save() }
// The table a query was opened from, with the text it was opened with.
export const originOf = id => origins[id]
export const setOrigin = (id, table, sql) => { origins[id] = { table, sql }; save() }
/** The open query of `table`, or undefined. */
export const queryOf = (table, open) => open.find(id => origins[id]?.table === table)
