// Carry out `tl ui show` in this tab. Another project and the project list
// are other addresses: the request waits in session storage and
// the page that opens there finishes it, so the answer is what is on screen.
import { clip, redacted } from '../lib/screen.js'
import { state } from '../lib/store.js'
import { catchUp, db, live, load } from '../host.js'
import { describe, ERROR, blocked, project, siteOf } from './state.js'
import { drawerOf, hasPage, open } from './open.js'
import { openRevision, revise } from './revisions.js'
import { settled, until } from './wait.js'

const PENDING = 'tensorlane.show'

/** Start showing `ask`; answers when it is on screen, or null when another page will. */
export async function show(id, ask, mode) {
  const url = address(ask, mode)
  if (url) {
    sessionStorage.setItem(PENDING, JSON.stringify({ id, ask, at: Date.now() }))
    location.assign(url)
    return null
  }
  return perform(ask)
}
/** The request this page load has to finish, if any. */
export function pending() {
  const kept = sessionStorage.getItem(PENDING)
  sessionStorage.removeItem(PENDING)
  const request = kept && JSON.parse(kept)
  return request && Date.now() - request.at < 60000 ? request : null
}

/** The page to load first, or null when this one can show it. */
function address(ask, mode) {
  if (!mode.projects && (ask.page === 'projects' || ask.project && ask.project !== project()))
    throw Error('this window shows one project, `tl ui --scan` serves several')
  if (ask.page === 'projects') return siteOf() === 'projects' ? null : '/?projects'
  const query = new URLSearchParams(), here = siteOf() === 'projects' ? null : project(), name = ask.project ?? here
  const branch = ask.branch ?? (name === here ? new URLSearchParams(location.search).get('branch') : null)
  if (mode.projects) {
    if (!name) throw Error('the tab shows the project list, name a project with --project')
    query.set('project', name)
  }
  if (siteOf() === 'workbench' && (!mode.projects || name === new URLSearchParams(location.search).get('project'))) return null
  if (branch) query.set('branch', branch)
  return '/' + (query.size ? '?' + query : '')
}

/** Show a run that began on the branch elsewhere. Only an ask needs this: the page finds such runs by itself, later. */
async function catchUpRun() {
  const { data, branch } = state, stays = () => data === state.data && branch === state.branch && !state.commit
  if (!stays()) return
  const latest = await db().runs.latest().then(r => r.info, () => null)   // none before the first run, and the page shows a lost connection itself
  if (stays() && live(latest) && (!live(state.run) || state.run.progress.run !== latest.progress.run || data.mode !== 'live')) await load({ quiet: true })
}

/** Show `ask` in the page as loaded, then describe the outcome. */
export async function perform(ask) {
  const drawer = drawerOf(ask)
  if (siteOf() === 'workbench') {
    await until(() => state.conn.status === 'ready' && state.data)
    // The local changes are those against the branch that is shown.
    if (ask.branch && ask.branch !== state.branch) await revise({ branch: ask.branch, commit: null })
    await catchUp()
    await catchUpRun()
    const { branch } = state
    if (ask.run) await openRevision(ask.run, !drawer && !hasPage(ask))
    if (state.branch !== branch) await catchUp()
    await open(ask)
  }
  await settled()
  // The drawer opens under whatever page is shown; that page's failure counts only if it was asked for too.
  const answer = await describe()
  const error = (drawer && !hasPage(ask) ? null : blocked(false) ?? answer.missing) ?? (drawer ? blocked(true) : null)
  // The list of errors holds the start of a long one.
  return error ? redacted({ ...answer, error, errors: answer.errors.filter(e => e !== clip(error, ERROR)) }) : answer
}
