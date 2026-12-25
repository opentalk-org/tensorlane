// Query history, kept per browser: {sql, latest, at, rows, ms}, newest first.
import { count, ago } from '../../lib/format.js'
import { menu } from '../../shell/menu.js'

const KEY = 'tensorlane.sql.history'
// Entries saved before scope and timing were recorded are bare strings.
export function recall() {
  try {
    const list = JSON.parse(localStorage.getItem(KEY)) || []
    return list.map(e => typeof e === 'string' ? { sql: e } : e).filter(e => typeof e?.sql === 'string')
  } catch { return [] }
}
export function remember(entry) {
  const list = [entry, ...recall().filter(e => e.sql !== entry.sql || Boolean(e.latest) !== Boolean(entry.latest))]
  localStorage.setItem(KEY, JSON.stringify(list.slice(0, 40)))
}

/** Click loads an entry; shift-click loads and runs it. */
export function historyMenu(anchor, pick) {
  const list = recall()
  menu(anchor, list.length ? list.map(e => ({
    label: e.sql.replace(/\s+/g, ' ').slice(0, 90),
    hint: [e.latest ? 'head' : 'commit', e.at && ago(e.at / 1000), e.rows != null && `${count(e.rows)}${e.truncated ? '+' : ''} rows`].filter(Boolean).join(', '),
    run: ev => pick(e, ev.shiftKey),
  })) : [{ label: 'No queries yet', run: () => {} }])
}
