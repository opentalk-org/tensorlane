// What this tab shows, for `tl ui tabs` and `tl ui state`. The page's own
// part (lib/screen.js) adds what the store and the URL do not hold.
import { state } from '../lib/store.js'
import { partOf, clip, redacted, HIDDEN } from '../lib/screen.js'
import { model } from '../graph/model.js'
import { projectName, runStatus, revisionOf, LOCAL } from '../host.js'
import { rows } from '../views/runs/commits.js'

/** 'projects', 'html' or 'workbench'; set once per page load (connect.js). */
let site = 'projects'
export const setSite = kind => { site = kind }
export const siteOf = () => site

const NAME = { lineage: 'graph', compare: 'changes' }
/** The key of the page on screen, as its part is registered. */
export const keyOf = () => site !== 'workbench' ? site : state.view === 'run' ? state.tab : state.view
const pageOf = key => key.startsWith('app:') ? 'app' : /^(view|page):/.test(key) ? 'html' : key.startsWith('src:') ? 'code' : key === 'data' ? state.sql ? 'sql' : 'table' : NAME[key] ?? key

export const project = () => projectName() || new URLSearchParams(location.search).get('project')

/** One line about the tab, sent whenever it changes. */
export function summary() {
  const key = keyOf(), page = pageOf(key)
  const what = page === 'code' ? key.slice(4) : page === 'table' ? `table ${state.table ?? ''}`.trim() : page === 'sql' ? `SQL ${state.sql}`
    : page === 'app' ? `app ${key.slice(4)}` : page === 'html' ? site === 'html' ? new URLSearchParams(location.search).get('view') : key.replace(/^(view|page:\d+)[:/]/, '') : page
  return { page, what, project: site === 'projects' ? null : project(), branch: state.branch, url: location.href }
}

const seen = el => el.checkVisibility?.({ visibilityProperty: true }) ?? el.offsetParent !== null
const find = selector => [...document.querySelectorAll(selector)].filter(seen)
/** An error panel's words, without its buttons. */
const reason = el => [...el.querySelectorAll('strong, p')].map(openText).filter(t => t && t !== 'Could not load').join(': ') || openText(el)
const textOf = el => el.innerText.replace(/\n{3,}/g, '\n\n').trim()

/** The words of an element, without what any element marked `data-secret` shows. Null without an element. */
const openText = el => el && [...document.querySelectorAll('[data-secret]')].map(textOf).filter(Boolean)
  .reduce((text, secret) => text.replaceAll(secret, HIDDEN), textOf(el))
const words = (el, limit) => el && clip(openText(el), limit)

/** The characters shown of one error in the list. */
export const ERROR = 500

/** Whether the page on screen is still being read or drawn. */
const loading = part => site === 'workbench' && !['ready', 'error'].includes(state.conn.status)
  || Boolean(part?.loading) || find('#stage .spinner, .site .spinner').length > 0

/** Whether the page on screen, or the open drawer, is still loading. */
export const busy = async () => loading(await partOf(keyOf())?.describe(false)) || Boolean(drawer(false)?.loading)
const drawer = full => site === 'workbench' && state.view === 'run' && state.layout.bottomOpen ? partOf('drawer')?.describe(full) : null

/** The error a page, or the drawer `below` it, shows in place of its content. */
export const blocked = below => find(below ? '#drawer .state.error' : '#stagewrap .state.error, .site .state.error, body > .state.error').map(el => redacted(reason(el)))[0] ?? null

function run() {
  const d = state.data
  if (!d) return null
  const local = revisionOf(d) === LOCAL
  return { commit: local ? LOCAL : d.commit, id: local ? null : d.run_id, message: rows().find(c => c.commit === (local ? LOCAL : d.commit))?.title, git: local ? null : d.git_sha,
    showing: d.mode === 'plan' ? 'what a run would do' : d.mode === 'live' ? 'the active run' : d.commit === d.head ? 'the latest run' : 'an earlier run',
    active: state.run && runStatus(state.run.progress) === 'running' ? state.run.progress.run : null }
}
function selection() {
  const { node, table, column, row } = state.sel
  const op = node && state.data?.nodes.find(n => n.id === node)
  return { table, operation: op?.name, column, _pos: row?._pos, _id: row?._id }
}
/** Text the person marked, in the page or in a field. */
function highlighted(limit) {
  const field = /** @type {any} */ (document.activeElement)
  const marked = getSelection(), secret = [...document.querySelectorAll('[data-secret], input[type=password]')]
  if (secret.some(el => field && el.contains(field) || (marked?.rangeCount && !marked.isCollapsed && marked.containsNode(el, true)))) return HIDDEN
  const typed = field?.matches?.('textarea, input') && field.type !== 'checkbox' ? field.value.slice(field.selectionStart ?? 0, field.selectionEnd ?? 0) : ''
  const text = typed || String(marked ?? '')
  return text.trim() ? clip(text, limit) : null
}

/** Everything on the screen; `full` adds the visible rows and text. */
export async function describe(full = false) {
  const key = keyOf(), limit = full ? 20000 : 1000
  const part = await partOf(key)?.describe(full) ?? {}
  const modal = find('dialog.modal[open]')[0]
  const below = drawer(full)
  const open = site !== 'workbench' ? [] : [...state.files, ...state.tables, ...state.queries.map(n => `SQL ${n}`), ...state.pages.map(id => id.replace(/^page:\d+\//, 'page:'))]
  const errors = [...new Set(find('.state.error, .err:not(details), .toast.error, .src-errors, .top-bad').map(el => clip(reason(el), ERROR)).filter(Boolean))]
  const whole = full && !part.rows && !part.text ? find('#stage .page:not([hidden]), .site-page:not([hidden])').map(openText).join('\n') : null
  return redacted({ ...summary(), run: site === 'workbench' ? run() : null, open, selection: site === 'workbench' && !part.selected ? selection() : null,
    highlighted: highlighted(limit), dialog: modal && { title: words(modal.querySelector('strong'), limit), text: words(modal.querySelector('.dbody'), limit) },
    drawer: below, ...(whole ? { text: clip(whole, limit) } : {}),
    ...part, errors: [...new Set([...errors, ...part.errors ?? []])], loading: loading(part) || Boolean(below?.loading) })
}

/** Table names, operations and files a target can name. */
export const names = () => ({ tables: state.data?.tables ?? [], nodes: state.data?.nodes ?? [], files: (state.data?.files ?? []).map(f => f.path),
  cards: state.data ? model(state.data).cards.filter(c => c.type === 'table') : [] })
