// Start and stop the project's apps. A scanning local Workbench runs them
// beside itself (session/ui/apps.rs), each on a port of its own.
import { state, set, go } from '../../lib/store.js'
import { db } from '../../host.js'

/** What the token of an app may use, as `SchemaApp::access` (tl-api) gives one that `tl app run` starts. */
export const APP_LIMITS = { requests_per_s: 100, rows: 10_000, bytes: 32 << 20, upload_bytes_per_min: 512 << 20 }

let allowed = false
/** Whether this window runs apps, as its server's mode says (main.js). */
export const allowApps = on => { allowed = Boolean(on) }
export const runsApps = () => allowed

const keyOf = name => `${state.branch}/${name}`
/** @returns {import('../../lib/types.js').AppRun} */
export const appOf = name => state.apps[keyOf(name)] ?? { status: 'unknown', port: null }
const keep = (key, app) => set({ apps: { ...state.apps, [key]: app } })
export const addressOf = port => `http://${location.hostname}:${port}/`

/** Whether this browser reaches the app's port; the answer itself stays unreadable. */
async function reaches(port) {
  try {
    await fetch(addressOf(port), { mode: 'no-cors', signal: AbortSignal.timeout(10000) })
    return true
  } catch { return false }
}

export async function startApp(name) {
  const key = keyOf(name), app = appOf(name)
  if (app.status === 'starting' || app.status === 'running') return
  keep(key, { status: 'starting', port: null })
  try {
    const port = await db().apps.start(name)
    keep(key, await reaches(port) ? { status: 'running', port } : { status: 'failed', port,
      error: `The app runs, but this browser cannot open ${addressOf(port)}. Another machine reaches it only if that port is open too; an HTTPS page cannot show it.` })
  } catch (error) {
    keep(key, { status: 'failed', port: null, error: error.message, output: error.output })
  }
}

export async function stopApp(name) {
  const key = keyOf(name)
  await db().apps.stop(name)
  keep(key, { status: 'stopped', port: null })
}

/** Learn whether the app runs, for example after a reload or when it ended by itself. */
export async function checkApp(name) {
  const key = keyOf(name), before = state.apps[key]
  if (before?.status === 'starting') return
  const port = await db().apps.status(name)
  if (state.apps[key] !== before || before?.port === port) return
  if (port) keep(key, { status: 'running', port })
  else if (before?.status !== 'failed') keep(key, { status: before?.status === 'running' ? 'ended' : 'stopped', port: null })
}

/** Show the app in its tab and start it. */
export function openApp(name) {
  go.page('app:' + name)
  startApp(name)
}
