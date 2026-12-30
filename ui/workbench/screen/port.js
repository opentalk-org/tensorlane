// This tab's end of the browser's connection, and who the browser belongs to.
import { randomId } from './id.js'
import { redacted } from '../lib/screen.js'

const TAB = 'tensorlane.tab', USED = 'tensorlane.used', ME = 'tensorlane.me'
/** @type {MessagePort | null} */
let port = null
// When the person last had this tab in front; 0 for one that only opened in the background.
let used = Number(sessionStorage.getItem(USED)), about = () => ({}), serial = 0, left = false
/** @type {Map<number, () => void>} */
const ticks = new Map()

export const connected = () => port != null

const system = () => /** @type {any} */ (navigator).userAgentData?.platform || /Mac|Windows|Linux|Android|iPhone|iPad/.exec(navigator.userAgent)?.[0] || ''
const browser = () => ['Edg', 'OPR', 'Firefox', 'Chrome', 'Safari'].map(name => navigator.userAgent.includes(name) && ({ Edg: 'Edge', OPR: 'Opera' }[name] || name)).find(Boolean) || 'Browser'
/** Who uses this browser: a random id kept in it, and the name they chose. */
export function me() {
  let kept
  try { kept = JSON.parse(localStorage.getItem(ME)) } catch { /* written again below */ }
  if (!kept?.id) {
    kept = { id: randomId(8), name: null }
    localStorage.setItem(ME, JSON.stringify(kept))
  }
  const label = [browser(), system()].filter(Boolean).join(' on ') + ` (${kept.id.slice(0, 4)})`
  return { browser: kept.id, name: kept.name || null, label }
}
export function rename(name) {
  localStorage.setItem(ME, JSON.stringify({ id: me().browser, name: name.trim() || null }))
  hello()
}

function touch() {
  used = Date.now()
  sessionStorage.setItem(USED, String(used))
}
/** Say what this tab shows; the listing of `tl ui tabs`. */
export function hello() {
  if (!port || left) return
  const focused = document.hasFocus()
  if (focused) touch()
  port.postMessage({ me: redacted(me()), hello: { ...redacted(about()), id: sessionStorage.getItem(TAB), used, focused, visible: !document.hidden } })
}
/** Whatever leaves this tab passes here or in `hello`, and neither lets a token through. */
export const answer = (id, value) => port?.postMessage({ answer: [id, redacted(value)] })

/** Resolve after `ms`, also in a hidden tab. */
export const tick = ms => new Promise(resolve => {
  if (!port) return void setTimeout(resolve, ms)
  ticks.set(++serial, () => resolve(undefined))
  port.postMessage({ tick: serial, ms })
})

/** Join the browser's connection. `summary()` describes the tab in a line, `obey` answers a command. */
export async function join(summary, obey) {
  about = summary
  if (!sessionStorage.getItem(TAB)) sessionStorage.setItem(TAB, randomId(5))
  if (typeof SharedWorker === 'function') {
    port = new SharedWorker('/workbench/screen/hub.worker.js', { type: 'module', name: 'tensorlane' }).port
  } else {
    const { attach } = await import('./client.js'), channel = new MessageChannel()
    attach(channel.port1)
    port = channel.port2
  }
  port.onmessage = ({ data }) => {
    if (data.ping) port?.postMessage({ pong: true })
    if (data.id) { sessionStorage.setItem(TAB, data.id); hello() }
    if (data.command) obey(data.command)
    if (data.ticked) { ticks.get(data.ticked)?.(); ticks.delete(data.ticked) }
  }
  hello()
  addEventListener('focus', hello)
  addEventListener('blur', () => { touch(); hello() })
  document.addEventListener('visibilitychange', hello)
  addEventListener('storage', e => { if (e.key === ME) hello() })
  // Leaving also hides the page: nothing may announce it again after its goodbye.
  addEventListener('pagehide', () => { left = true; port?.postMessage({ bye: true }) })
  addEventListener('pageshow', e => { if (e.persisted) { left = false; hello() } })
}
